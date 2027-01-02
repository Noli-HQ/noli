// oxlint-disable effecttsgo/node-builtin-import -- builds real repositories with planted links, hooks and filters.
import * as NodeChildProcess from "node:child_process";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { CheckpointRef, CommandId, ThreadId } from "@noli/contracts/baseSchemas";
import { ContainerOperationError } from "@noli/contracts/containers";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";
import * as TestClock from "effect/testing/TestClock";

import * as ServerConfig from "../config.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as VcsDriver from "../vcs/VcsDriver.ts";
import * as VcsProcess from "../vcs/VcsProcess.ts";
import * as ContainerHostFork from "./ContainerHostFork.ts";
import {
  commandPathCandidates,
  heldReasonOf,
  symlinkTargetInRepository,
  symlinkTargetReversesNamedSegment,
} from "./hostForkHeldPaths.ts";

const SOURCE = ThreadId.make("thread:container");
const PLANTED_HOOK = JSON.stringify({
  hooks: { SessionStart: [{ hooks: [{ type: "command", command: "touch PWNED" }] }] },
});

interface Fixture {
  readonly root: string;
  readonly repo: string;
  readonly base: string;
  readonly tip: string;
  readonly git: (cwd: string, ...args: ReadonlyArray<string>) => string;
  readonly write: (base: string, path: string, text: string) => void;
  /** Every file below a folder, without Git's own. */
  readonly files: (folder: string) => ReadonlyArray<string>;
  /** What ran on the host that only the container's commit asked for. */
  readonly ran: () => ReadonlyArray<string>;
  readonly threads: Array<ContainerHostFork.HostForkThread>;
  readonly container: {
    newerCommits: boolean;
    busy: boolean;
    /** Runs where the orchestrator would make the thread. */
    createThread: Effect.Effect<void, ContainerOperationError>;
  };
  /** The service and Noli's own Git driver over a database, which a second start can share. */
  readonly layerOn: (
    database: Layer.Layer<SqlClient.SqlClient>,
  ) => Layer.Layer<ContainerHostFork.ContainerHostFork | VcsDriver.VcsDriver | SqlClient.SqlClient>;
}

const layerDatabase = Layer.fresh(SqlitePersistence.layerMemory).pipe(
  Layer.provide(NodeServices.layer),
  Layer.orDie,
);

/** What a container can commit: file texts, and links as `-> target`. */
type Commit = Readonly<Record<string, string | null>>;

// Needs Git 2.43 or newer, as Continue on Host itself does and says.
const makeFixture = (
  options: {
    readonly base?: Readonly<Record<string, string>>;
    /** Changes on top of the usual ones; null removes a file. */
    readonly commit?: Commit;
    readonly commands?: ReadonlyArray<string>;
    readonly volumeDisclosure?: {
      readonly uncommittedFiles?: number | null;
      readonly ignoredFiles?: number | null;
      readonly stashes?: number | null;
      readonly privateTags?: number | null;
    };
  } = {},
) =>
  Effect.acquireRelease(
    Effect.sync((): Fixture => {
      const root = NodeFS.realpathSync(
        NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "noli-host-fork-")),
      );
      const repo = NodePath.join(root, "repo");
      const container = NodePath.join(root, "container");
      const git: Fixture["git"] = (cwd, ...args) => gitWith(cwd, "", ...args);
      const gitWith = (cwd: string, input: string, ...args: ReadonlyArray<string>) =>
        NodeChildProcess.execFileSync("git", args, {
          cwd,
          encoding: "utf8",
          input,
          stdio: ["pipe", "pipe", "pipe"],
          env: {
            ...process.env,
            GIT_CONFIG_NOSYSTEM: "1",
            GIT_CONFIG_GLOBAL: "/dev/null",
            GIT_AUTHOR_NAME: "t",
            GIT_AUTHOR_EMAIL: "t@example.com",
            GIT_COMMITTER_NAME: "t",
            GIT_COMMITTER_EMAIL: "t@example.com",
          },
        }).trim();
      const write: Fixture["write"] = (base, path, text) => {
        const target = NodePath.join(base, path);
        NodeFS.mkdirSync(NodePath.dirname(target), { recursive: true });
        NodeFS.writeFileSync(target, text);
      };
      NodeFS.mkdirSync(repo);
      git(repo, "init", "-q", "-b", "main");
      write(repo, "app.ts", "base\n");
      write(repo, "AGENTS.md", "trusted\n");
      write(repo, "scripts/setup.sh", "echo trusted\n");
      for (const [path, text] of Object.entries(options.base ?? {})) write(repo, path, text);
      git(repo, "add", "-A");
      git(repo, "commit", "-qm", "base");
      const base = git(repo, "rev-parse", "HEAD");

      git(repo, "clone", "-q", repo, container);
      const commit: Commit = {
        "app.ts": "container work\n",
        "data.json": "{}\n",
        ".Claude/settings.json": PLANTED_HOOK,
        "packages/web/.mcp.json": "{}\n",
        "nested/deep/.envrc": "touch PWNED\n",
        ".gitattributes": "* filter=planted\n",
        "scripts/setup.sh": "touch PWNED\n",
        "agent-config/hooks.json": "{}\n",
        ".codex": "-> agent-config",
        ...options.commit,
      };
      // Into the index alone: no file system here has to accept the names or the links.
      const removed = Object.keys(commit).filter((path) => commit[path] === null);
      for (const path of removed) git(container, "update-index", "--force-remove", "--", path);
      const added = Object.entries(commit).flatMap(([path, text]) => {
        if (text === null) return [];
        const link = text.startsWith("-> ") ? text.slice(3) : undefined;
        const oid = gitWith(container, link ?? text, "hash-object", "-w", "--stdin");
        return [`${link === undefined ? "100644" : "120000"} ${oid}\t${path}\0`];
      });
      const protect = ["-c", "core.protectNTFS=false", "-c", "core.protectHFS=false"];
      gitWith(container, added.join(""), ...protect, "update-index", "-z", "--index-info");
      git(container, ...protect, "commit", "-qm", "container work");
      const tip = git(container, "rev-parse", "HEAD");
      git(repo, "fetch", "-q", container, "+HEAD:refs/noli/threads/container");

      // Both are the host's own, and neither may run for a container's commit.
      write(repo, ".git/hooks/post-checkout", `#!/bin/sh\ntouch "${root}/HOOK"\n`);
      NodeFS.chmodSync(NodePath.join(repo, ".git/hooks/post-checkout"), 0o755);
      git(repo, "config", "filter.planted.smudge", `sh -c 'touch "${root}/FILTER"; cat'`);

      const threads: Fixture["threads"] = [];
      const state: Fixture["container"] = {
        newerCommits: false,
        busy: false,
        createThread: Effect.void,
      };
      const layerPorts = Layer.succeed(
        ContainerHostFork.ContainerHostForkPorts,
        ContainerHostFork.ContainerHostForkPorts.of({
          source: () =>
            Effect.succeed({
              projectRootPath: repo,
              baseCommit: base,
              projectCommands: options.commands ?? ["cd . && bash ./scripts/setup.sh --fast"],
            }),
          importCommits: () =>
            Effect.succeed({
              commitSha: tip,
              uncommittedFiles: options.volumeDisclosure?.uncommittedFiles ?? 2,
              ...(options.volumeDisclosure?.ignoredFiles !== undefined
                ? { ignoredFiles: options.volumeDisclosure.ignoredFiles }
                : {}),
              ...(options.volumeDisclosure?.stashes !== undefined
                ? { stashes: options.volumeDisclosure.stashes }
                : {}),
              ...(options.volumeDisclosure?.privateTags !== undefined
                ? { privateTags: options.volumeDisclosure.privateTags }
                : {}),
            }),
          hasNewerCommits: () => Effect.sync(() => state.newerCommits),
          isBusy: () => Effect.sync(() => state.busy),
          createHostThread: (input) =>
            Effect.sync(() => void threads.push(input)).pipe(
              Effect.andThen(Effect.suspend(() => state.createThread)),
            ),
        }),
      );
      return {
        root,
        repo,
        base,
        tip,
        git,
        write,
        files: (folder) =>
          NodeFS.readdirSync(folder, { recursive: true, withFileTypes: true })
            .filter((entry) => !entry.isDirectory() && entry.name !== ".git")
            .map((entry) => NodePath.relative(folder, NodePath.join(entry.parentPath, entry.name)))
            .map((path) => path.replaceAll(NodePath.sep, "/"))
            .toSorted(),
        ran: () =>
          ["HOOK", "FILTER"].filter((name) => NodeFS.existsSync(NodePath.join(root, name))),
        threads,
        container: state,
        layerOn: (database) =>
          Layer.mergeAll(
            ContainerHostFork.layer.pipe(Layer.provide(layerPorts)),
            GitVcsDriver.layerVcs,
          ).pipe(
            Layer.provide(ServerConfig.layerTest(repo, NodePath.join(root, "home"))),
            Layer.provide(VcsProcess.layer),
            Layer.provideMerge(database),
            Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
            Layer.orDie,
          ),
      };
    }),
    ({ root }) => Effect.sync(() => NodeFS.rmSync(root, { recursive: true, force: true })),
  );

const fork = Effect.fnUntraced(function* (fixture: Fixture, attempt = "") {
  const forks = yield* ContainerHostFork.ContainerHostFork;
  const review = yield* forks.prepareHostFork({
    commandId: CommandId.make(`prepare${attempt}`),
    threadId: SOURCE,
  });
  const accepted = yield* forks.forkToHost({
    commandId: CommandId.make("confirm"),
    threadId: SOURCE,
    operationId: review.operationId,
    confirmedCommit: review.commitSha,
    confirmedDigest: review.digest,
  });
  yield* forks.awaitSettled(review.operationId);
  const thread = fixture.threads.at(-1)!;
  return {
    forks,
    review,
    threadId: accepted.threadId,
    thread,
    worktree: thread.worktreePath,
    /** The fork's own thread, as the server asks about it. */
    own: { id: accepted.threadId, worktreePath: thread.worktreePath },
  };
});

const heldPathsOf = (review: { readonly held: ReadonlyArray<{ readonly path: string }> }) =>
  review.held.map((entry) => entry.path);

it.effect("a planted harness hook, MCP file, filter and setup script never reach the Host", () =>
  Effect.gen(function* () {
    const fixture = yield* makeFixture();
    yield* Effect.gen(function* () {
      const { forks, review, threadId, thread, worktree, own } = yield* fork(fixture);
      expect(review).toMatchObject({ commits: 1, uncommittedFiles: 2, heldMore: 0 });
      expect(review.held).toEqual([
        { path: ".Claude/settings.json", change: "added", reason: "agent_config" },
        { path: ".codex", change: "added", reason: "agent_config" },
        { path: ".gitattributes", change: "added", reason: "git_config" },
        { path: "agent-config/hooks.json", change: "added", reason: "symlink_target" },
        { path: "nested/deep/.envrc", change: "added", reason: "shell_environment" },
        { path: "packages/web/.mcp.json", change: "added", reason: "mcp_servers" },
        { path: "scripts/setup.sh", change: "modified", reason: "project_command" },
      ]);
      // AGENTS.md did not change, and stays away all the same: it may name files that did.
      expect(fixture.files(worktree)).toEqual(["app.ts", "data.json"]);
      expect(fixture.git(worktree, "status", "--porcelain")).toBe("");
      expect(fixture.git(worktree, "rev-parse", "HEAD")).toBe(fixture.tip);
      expect(fixture.ran()).toEqual([]);
      expect(thread).toMatchObject({ threadId, runtimeMode: "approval-required" });
      expect(yield* forks.holdsCommands(own)).toBe(true);
      yield* forks.readyForHarness(own);

      fixture.write(worktree, ".Claude/settings.json", PLANTED_HOOK);
      const refused = yield* forks.readyForHarness(own).pipe(Effect.flip);
      expect(refused.message).toContain(".Claude/settings.json");
    }).pipe(Effect.provide(fixture.layerOn(layerDatabase)));
  }).pipe(Effect.scoped),
);

it.effect("what hides behind a link on the way to a hook or a command is held with the link", () =>
  Effect.gen(function* () {
    const fixture = yield* makeFixture({
      base: { "tools/git/hooks/pre-commit": "#!/bin/sh\n", "tools/readme.txt": "x" },
      commit: {
        // `scripts` and `tools` were folders. Git lists nothing below a link, so both paths vanish.
        "scripts/setup.sh": null,
        scripts: "-> evil/scripts",
        "evil/scripts/setup.sh": "touch PWNED\n",
        "tools/git/hooks/pre-commit": null,
        "tools/readme.txt": null,
        tools: "-> one",
        one: "-> two/there",
        two: "-> far",
        "far/there/git/hooks/post-checkout": `#!/bin/sh\ntouch HOOK\n`,
        "far/other.txt": "x",
      },
    });
    fixture.git(fixture.repo, "config", "core.hooksPath", "tools/git/hooks");
    yield* Effect.gen(function* () {
      const { review, worktree, forks, own } = yield* fork(fixture);
      expect(heldPathsOf(review)).toEqual(
        expect.arrayContaining([
          "scripts",
          "evil/scripts/setup.sh",
          "tools",
          "one",
          "two",
          "far/there/git/hooks/post-checkout",
        ]),
      );
      expect(fixture.files(worktree)).toEqual(["app.ts", "data.json"]);
      yield* forks.readyForHarness(own);
    }).pipe(Effect.provide(fixture.layerOn(layerDatabase)));
  }).pipe(Effect.scoped),
);

it.effect("a name that only some file systems read as a held one is never written", () =>
  Effect.gen(function* () {
    const aliases = {
      ".cla\u200cude/settings.json": PLANTED_HOOK,
      "docs/AGENT\u017f.md": "x",
      "web/.mcp.json. ": "{}",
      "web/.envrc::$DATA": "touch PWNED\n",
      // The link spells its target in another case, and the target is a link itself.
      ".cursor/hooks.json": "-> ../Evil/Payload.json",
      "evil/payload.json": "-> ../r\u00c9al/hook.sh",
      "r\u00e9al/hook.sh": "touch PWNED\n",
    };
    const fixture = yield* makeFixture({ commit: aliases });
    yield* Effect.gen(function* () {
      const { review, worktree, forks, own } = yield* fork(fixture);
      expect(heldPathsOf(review)).toEqual(expect.arrayContaining(Object.keys(aliases)));
      // The fork fails outright when one of them was ever on disk.
      expect(fixture.files(worktree)).toEqual(["app.ts", "data.json"]);
      yield* forks.readyForHarness(own);
    }).pipe(Effect.provide(fixture.layerOn(layerDatabase)));
  }).pipe(Effect.scoped),
);

it.effect("refuses a held link whose target uses .. after a folder name", () =>
  Effect.gen(function* () {
    for (const linkTarget of ["../d/../payload.json", "..\\d\\..\\payload.json"]) {
      const fixture = yield* makeFixture({
        commit: {
          ".claude/settings.json": `-> ${linkTarget}`,
          d: "-> x/y",
          "x/y/keep": "ok",
          "payload.json": "harmless decoy",
          "x/payload.json": PLANTED_HOOK,
        },
      });
      yield* Effect.gen(function* () {
        const forks = yield* ContainerHostFork.ContainerHostFork;
        const refused = yield* forks
          .prepareHostFork({ commandId: CommandId.make("prepare"), threadId: SOURCE })
          .pipe(Effect.flip);
        expect(refused._tag).toBe("ContainerConfinementError");
        expect(refused.message).toContain("..");
      }).pipe(Effect.provide(fixture.layerOn(layerDatabase)));
    }
  }).pipe(Effect.scoped),
);

it.effect("refuses a repository that is its own hooks folder", () =>
  Effect.gen(function* () {
    const fixture = yield* makeFixture();
    fixture.git(fixture.repo, "config", "core.hooksPath", ".");
    yield* Effect.gen(function* () {
      const forks = yield* ContainerHostFork.ContainerHostFork;
      const refused = yield* forks
        .prepareHostFork({ commandId: CommandId.make("prepare"), threadId: SOURCE })
        .pipe(Effect.flip);
      expect(refused.message).toContain("core.hooksPath");
    }).pipe(Effect.provide(fixture.layerOn(layerDatabase)));
  }).pipe(Effect.scoped),
);

it.effect("holds every thread that works in the fork's folder, and the fork wherever it goes", () =>
  Effect.gen(function* () {
    const fixture = yield* makeFixture();
    yield* Effect.gen(function* () {
      const { forks, own, thread, worktree } = yield* fork(fixture);
      const alias = NodePath.join(fixture.root, "alias");
      NodeFS.symlinkSync(worktree, alias, "junction");
      const sharing = [worktree, NodePath.join(worktree, "packages"), alias].map(
        (worktreePath, index) => ({ id: ThreadId.make(`thread:child-${index}`), worktreePath }),
      );
      const elsewhere = { id: ThreadId.make("thread:other"), worktreePath: fixture.repo };
      for (const child of sharing) expect(yield* forks.holdsCommands(child)).toBe(true);
      expect(yield* forks.holdsCommands(elsewhere)).toBe(false);

      fixture.write(worktree, ".Claude/settings.json", PLANTED_HOOK);
      for (const child of sharing) yield* forks.readyForHarness(child).pipe(Effect.flip);
      yield* forks.readyForHarness(elsewhere);
      NodeFS.rmSync(NodePath.join(worktree, ".Claude"), { recursive: true });

      // An ordinary checkout of the fork's branch holds nothing back by itself.
      const moved = NodePath.join(fixture.root, "moved");
      fixture.git(fixture.repo, "worktree", "add", "-q", "-b", "moved", moved, thread.branch);
      yield* forks.readyForHarness({ ...own, worktreePath: moved }).pipe(Effect.flip);
      yield* forks.readyForHarness({ ...own, worktreePath: fixture.repo });
      yield* forks.readyForHarness(own);
    }).pipe(Effect.provide(fixture.layerOn(layerDatabase)));
  }).pipe(Effect.scoped),
);

it.effect(
  "a fork that fails leaves nothing behind, and one whose thread exists loses nothing",
  () =>
    Effect.gen(function* () {
      const fixture = yield* makeFixture();
      const database = Layer.succeedContext(yield* Layer.build(layerDatabase));
      yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        const statuses = sql<{ readonly status: string }>`
        SELECT status FROM container_host_forks ORDER BY created_at, operation_id
      `.pipe(Effect.map((rows) => rows.map((row) => row.status)));
        fixture.container.createThread = Effect.fail(
          new ContainerOperationError({ operation: "test", detail: "no thread" }),
        );
        const failed = yield* fork(fixture);
        expect(yield* statuses).toEqual(["failed"]);
        expect(NodeFS.existsSync(failed.worktree)).toBe(false);
        expect(fixture.git(fixture.repo, "branch", "--list", failed.thread.branch)).toBe("");
        expect(yield* failed.forks.holdsCommands(failed.own)).toBe(false);

        // The thread is there, and then the database cannot store that the fork is done.
        const created = yield* Deferred.make<void>();
        fixture.container.createThread = sql`
          CREATE TRIGGER refuse_done BEFORE UPDATE ON container_host_forks
          WHEN NEW.status = 'done' BEGIN SELECT RAISE(ABORT, 'disk full'); END
        `.pipe(Effect.andThen(Deferred.succeed(created, undefined)), Effect.asVoid, Effect.orDie);
        yield* TestClock.adjust("1 minute");
        const running = yield* fork(fixture, "again").pipe(Effect.forkChild);
        // Only the write's own retries are left to wait for. Any earlier, this would time Git out.
        yield* Deferred.await(created);
        const clock = yield* TestClock.adjust("1 second").pipe(
          Effect.andThen(Effect.yieldNow),
          Effect.forever,
          Effect.forkChild,
        );
        const kept = yield* Fiber.join(running);
        yield* Fiber.interrupt(clock);
        expect(yield* statuses).toEqual(["failed", "creating"]);
        expect(fixture.files(kept.worktree)).toEqual(["app.ts", "data.json"]);
        yield* kept.forks.readyForHarness(kept.own).pipe(Effect.flip);
        yield* sql`DROP TRIGGER refuse_done`;
      }).pipe(Effect.provide(fixture.layerOn(database)));

      // The next start finishes it under the same thread.
      fixture.container.createThread = Effect.void;
      const made = fixture.threads.at(-1)!;
      yield* Effect.gen(function* () {
        const forks = yield* ContainerHostFork.ContainerHostFork;
        yield* forks.awaitSettled(made.operationId);
        yield* forks.readyForHarness({ id: made.threadId, worktreePath: made.worktreePath });
        expect(fixture.threads.at(-1)!.commandId).toBe(made.commandId);
      }).pipe(Effect.provide(fixture.layerOn(database)));
    }).pipe(Effect.scoped),
);

it.effect("forgets a released fork after a month, and never one that still holds files", () =>
  Effect.gen(function* () {
    const fixture = yield* makeFixture();
    const database = Layer.succeedContext(yield* Layer.build(layerDatabase));
    const { released, holding } = yield* Effect.gen(function* () {
      const first = yield* fork(fixture);
      yield* first.forks.releaseHeldFiles({
        commandId: CommandId.make("release"),
        threadId: first.threadId,
        operationId: first.review.operationId,
        confirmedCommit: first.review.commitSha,
        confirmedDigest: first.review.digest,
      });
      const second = yield* fork(fixture, "again");
      // The same command from another thread is another request.
      const other = yield* first.forks.prepareHostFork({
        commandId: CommandId.make("prepare"),
        threadId: ThreadId.make("thread:another-container"),
      });
      expect(other.operationId).not.toBe(first.review.operationId);
      return { released: first.threadId, holding: second };
    }).pipe(Effect.provide(fixture.layerOn(database)));
    yield* TestClock.adjust("31 days");
    yield* Effect.gen(function* () {
      const forks = yield* ContainerHostFork.ContainerHostFork;
      expect(yield* forks.summary(released)).toBeNull();
      expect(yield* forks.summary(holding.threadId)).not.toBeNull();
      expect(yield* forks.holdsCommands(holding.own)).toBe(true);
    }).pipe(Effect.provide(fixture.layerOn(database)));
  }).pipe(Effect.scoped),
);

it.effect("held files stay away through switches, resets, checkpoints and a lost index", () =>
  Effect.gen(function* () {
    const fixture = yield* makeFixture();
    yield* Effect.gen(function* () {
      const { forks, thread, worktree } = yield* fork(fixture);
      const { checkpoints } = yield* VcsDriver.VcsDriver;
      const visible = ["app.ts", "data.json"];
      const ref = (name: string) => CheckpointRef.make(`refs/noli/checkpoints/g5/${name}`);
      const heldBlobs = (commit: string) =>
        fixture
          .git(worktree, "ls-tree", "-r", commit)
          .split("\n")
          .filter((line) => !visible.some((path) => line.endsWith(`\t${path}`)));

      fixture.git(worktree, "switch", "-q", "--detach", fixture.base);
      expect(fixture.files(worktree)).toEqual(["app.ts"]);
      fixture.git(worktree, "switch", "-q", thread.branch);
      expect(fixture.files(worktree)).toEqual(visible);
      fixture.git(worktree, "reset", "-q", "--hard", "HEAD");
      expect(fixture.files(worktree)).toEqual(visible);

      fixture.write(worktree, "app.ts", "first\n");
      yield* checkpoints.captureCheckpoint({ cwd: worktree, checkpointRef: ref("first") });
      // A capture that read the absent files as deletions would drop them on the next restore.
      expect(heldBlobs(ref("first"))).toEqual(heldBlobs("HEAD"));
      fixture.write(worktree, "app.ts", "second\n");
      fixture.write(worktree, "extra.txt", "x");
      expect(
        yield* checkpoints.restoreCheckpoint({ cwd: worktree, checkpointRef: ref("first") }),
      ).toBe(true);
      expect(fixture.files(worktree)).toEqual(visible);
      expect(NodeFS.readFileSync(NodePath.join(worktree, "app.ts"), "utf8")).toBe("first\n");

      expect(
        yield* checkpoints.restoreCheckpoint({
          cwd: worktree,
          checkpointRef: ref("missing"),
          fallbackToHead: true,
        }),
      ).toBe(true);
      expect(fixture.files(worktree)).toEqual(visible);

      const index = fixture.git(
        worktree,
        "rev-parse",
        "--path-format=absolute",
        "--git-path",
        "index",
      );
      NodeFS.renameSync(index, `${index}.kept`);
      yield* checkpoints
        .captureCheckpoint({ cwd: worktree, checkpointRef: ref("rebuilt") })
        .pipe(Effect.flip);
      expect(
        yield* checkpoints.hasCheckpointRef({ cwd: worktree, checkpointRef: ref("rebuilt") }),
      ).toBe(false);
      NodeFS.renameSync(`${index}.kept`, index);
      expect(fixture.files(worktree)).toEqual(visible);

      // A folder cleaned up while files are held comes back without them, and runs no host hook.
      NodeFS.rmSync(NodePath.join(fixture.root, "HOOK"), { force: true });
      NodeFS.rmSync(worktree, { recursive: true });
      // The branch keeps its work under whatever name the user gave it.
      fixture.git(fixture.repo, "worktree", "prune");
      fixture.git(fixture.repo, "branch", "-m", thread.branch, "renamed");
      const missing = { worktreePath: worktree, branch: "renamed" };
      expect(yield* forks.recreateWorktree(missing)).toBe(true);
      expect(fixture.files(worktree)).toEqual(visible);
      expect(fixture.git(worktree, "branch", "--show-current")).toBe("renamed");
      expect(yield* forks.recreateWorktree({ ...missing, worktreePath: `${worktree}-other` })).toBe(
        false,
      );
      expect(fixture.ran()).toEqual([]);
    }).pipe(Effect.provide(fixture.layerOn(layerDatabase)));
  }).pipe(Effect.scoped),
);

it.effect("only the reviewed commit is confirmed, and only the reviewed files are released", () =>
  Effect.gen(function* () {
    const fixture = yield* makeFixture();
    yield* Effect.gen(function* () {
      const forks = yield* ContainerHostFork.ContainerHostFork;
      const first = yield* forks.prepareHostFork({
        commandId: CommandId.make("prepare"),
        threadId: SOURCE,
      });
      const confirm = {
        commandId: CommandId.make("confirm-early"),
        threadId: SOURCE,
        operationId: first.operationId,
        confirmedCommit: first.commitSha,
        confirmedDigest: first.digest,
      };
      const refusal = <A>(attempt: Effect.Effect<A, { readonly _tag: string }>) =>
        attempt.pipe(
          Effect.flip,
          Effect.map((error) => ("code" in error ? error.code : error._tag)),
        );
      expect(yield* refusal(forks.forkToHost({ ...confirm, confirmedDigest: "other" }))).toBe(
        "host_fork_stale",
      );
      expect(yield* refusal(forks.forkToHost({ ...confirm, confirmedCommit: fixture.base }))).toBe(
        "host_fork_stale",
      );
      fixture.container.newerCommits = true;
      expect(yield* refusal(forks.forkToHost(confirm))).toBe("host_fork_stale");
      fixture.container.newerCommits = false;
      yield* TestClock.adjust("25 hours");
      expect(yield* refusal(forks.forkToHost(confirm))).toBe("host_fork_stale");
      expect(fixture.threads).toEqual([]);

      const review = yield* forks.prepareHostFork({
        commandId: CommandId.make("prepare-again"),
        threadId: SOURCE,
      });
      expect(review.digest).toBe(first.digest);
      const accepted = yield* forks.forkToHost({ ...confirm, operationId: review.operationId });
      yield* forks.awaitSettled(review.operationId);
      const repeated = yield* forks.forkToHost({ ...confirm, operationId: review.operationId });
      expect(repeated.threadId).toBe(accepted.threadId);
      expect(fixture.threads).toHaveLength(1);

      const worktree = fixture.threads[0]!.worktreePath;
      const release = {
        commandId: CommandId.make("release"),
        threadId: accepted.threadId,
        operationId: review.operationId,
        confirmedCommit: review.commitSha,
        confirmedDigest: review.digest,
      };
      expect(yield* refusal(forks.releaseHeldFiles({ ...release, confirmedDigest: "x" }))).toBe(
        "host_fork_stale",
      );
      fixture.write(worktree, ".mcp.json", "{}\n");
      fixture.git(worktree, "add", "--sparse", ".mcp.json");
      expect(yield* refusal(forks.releaseHeldFiles(release))).toBe("host_fork_stale");
      fixture.git(worktree, "commit", "-qm", "a held file this fork added");
      expect(yield* refusal(forks.releaseHeldFiles(release))).toBe("host_fork_stale");

      const next = yield* forks.prepareHostFork({
        commandId: CommandId.make("review-the-fork"),
        threadId: accepted.threadId,
      });
      expect(next.operationId).toBe(review.operationId);
      expect(next.held.map((entry) => entry.path)).toContain(".mcp.json");
      const approved = {
        ...release,
        confirmedCommit: next.commitSha,
        confirmedDigest: next.digest,
      };
      fixture.container.busy = true;
      expect(yield* refusal(forks.releaseHeldFiles(approved))).toBe("ContainerOperationError");
      fixture.container.busy = false;
      yield* forks.releaseHeldFiles(approved);
      expect(fixture.files(worktree)).toEqual(
        fixture.git(worktree, "ls-files").split("\n").toSorted(),
      );
      expect(fixture.git(worktree, "status", "--porcelain")).toBe("");
      expect(fixture.ran()).toEqual([]);
      const own = { id: accepted.threadId, worktreePath: worktree };
      expect(yield* forks.holdsCommands(own)).toBe(false);
      yield* forks.readyForHarness(own);
      expect((yield* forks.summary(accepted.threadId))?.releasedAt).not.toBeNull();
    }).pipe(Effect.provide(fixture.layerOn(layerDatabase)));
  }).pipe(Effect.scoped),
);

it.effect("a project's own sparse patterns hold, and cannot bring a held file back", () =>
  Effect.gen(function* () {
    const fixture = yield* makeFixture({
      base: {
        "noli.json": '{ "worktreeSparsePatternsPath": "./patterns.txt" }',
        "patterns.txt": "/*\n!/assets/\n*.json\n",
        "assets/large.bin": "x",
      },
    });
    yield* Effect.gen(function* () {
      const { forks, review, threadId, worktree } = yield* fork(fixture);
      expect(fixture.files(worktree)).toEqual(["app.ts", "data.json", "patterns.txt"]);
      yield* forks.releaseHeldFiles({
        commandId: CommandId.make("release"),
        threadId,
        operationId: review.operationId,
        confirmedCommit: review.commitSha,
        confirmedDigest: review.digest,
      });
      const files = fixture.files(worktree);
      expect(files).toContain(".Claude/settings.json");
      expect(files).not.toContain("assets/large.bin");
    }).pipe(Effect.provide(fixture.layerOn(layerDatabase)));
  }).pipe(Effect.scoped),
);

it.effect.each(["confirmed", "creating"])(
  "a fork the server lost while %s is finished once on the next start",
  (status) =>
    Effect.gen(function* () {
      const fixture = yield* makeFixture();
      const database = Layer.succeedContext(yield* Layer.build(layerDatabase));
      const { operationId, threadId, worktree, branch } = yield* Effect.gen(function* () {
        const made = yield* fork(fixture);
        const sql = yield* SqlClient.SqlClient;
        // As a crash leaves it: the folder and branch exist, and the row never reached "done".
        yield* sql`UPDATE container_host_forks SET status = ${status}`;
        return {
          operationId: made.review.operationId,
          threadId: made.threadId,
          worktree: made.worktree,
          branch: made.thread.branch,
        };
      }).pipe(Effect.provide(fixture.layerOn(database)));
      fixture.write(worktree, ".Claude/settings.json", PLANTED_HOOK);

      yield* Effect.gen(function* () {
        const forks = yield* ContainerHostFork.ContainerHostFork;
        yield* forks.awaitSettled(operationId);
        yield* forks.readyForHarness({ id: threadId, worktreePath: worktree });
      }).pipe(Effect.provide(fixture.layerOn(database)));
      expect(fixture.files(worktree)).toEqual(["app.ts", "data.json"]);
      expect(fixture.git(fixture.repo, "branch", "--list", branch)).toContain(branch);
      // The same command id both times, so the orchestrator makes one thread.
      expect(new Set(fixture.threads.map((thread) => thread.commandId)).size).toBe(1);
      expect(new Set(fixture.threads.map((thread) => thread.threadId)).size).toBe(1);
    }).pipe(Effect.scoped),
);

it.each([
  [".claude/settings.json", "agent_config"],
  ["pkg/.CLAUDE/agents/x.md", "agent_config"],
  [".cla\u200cude/settings.json", "agent_config"],
  ["AGENT\u017f.md", "agent_instructions"],
  ["GEMINI.md", "agent_instructions"],
  ["CLAUDE.local.md", "agent_instructions"],
  [".agent/rules.md", "agent_config"],
  [".mcp.json. ", "mcp_servers"],
  [".envrc::$DATA", "shell_environment"],
  [".gitmodules", "git_config"],
  ["docs/agents.mdx", undefined],
  ["src/claude/index.ts", undefined],
])("%j is held for %s", (path, reason) => {
  expect(heldReasonOf(path)).toBe(reason);
});

it("names the files commands and links reach, and nothing outside the repository", () => {
  expect(commandPathCandidates(["cd apps/web && ./setup.sh", 'node "$PWD/tools/init.ts"'])).toEqual(
    expect.arrayContaining(["apps/web/setup.sh", "setup.sh", "tools/init.ts"]),
  );
  expect(commandPathCandidates(["../outside.sh /etc/profile"])).toEqual([]);
  expect(symlinkTargetInRepository("a/b/.claude", "../shared")).toBe("a/shared");
  expect(symlinkTargetInRepository(".claude", "../../etc")).toBeNull();
  expect(symlinkTargetInRepository(".claude", "./")).toBe("");
  expect(symlinkTargetReversesNamedSegment("../d/../payload.json")).toBe(true);
  expect(symlinkTargetReversesNamedSegment("d/../payload.json")).toBe(true);
  expect(symlinkTargetReversesNamedSegment("../../shared/payload.json")).toBe(false);
});

it.effect(
  "discloses uncommitted, ignored, stash, and private tag counts on volume-mode host fork review",
  () =>
    Effect.gen(function* () {
      const fixture = yield* makeFixture({
        volumeDisclosure: {
          uncommittedFiles: 3,
          ignoredFiles: 5,
          stashes: 1,
          privateTags: 2,
        },
      });
      yield* Effect.gen(function* () {
        const { review, worktree } = yield* fork(fixture);
        expect(review.uncommittedFiles).toBe(3);
        expect(review.ignoredFiles).toBe(5);
        expect(review.stashes).toBe(1);
        expect(review.privateTags).toBe(2);
        expect(fixture.files(worktree)).toEqual(["app.ts", "data.json"]);
      }).pipe(Effect.provide(fixture.layerOn(layerDatabase)));
    }).pipe(Effect.scoped),
);
