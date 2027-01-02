// oxlint-disable effecttsgo/node-builtin-import -- drives mock Unix control sockets and temporary overlay directories for M2-A unit tests.
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodeNet from "node:net";
import * as NodePath from "node:path";

import { describe, expect, it } from "@effect/vitest";
import { AccountId, type AccountRecord } from "@noli/contracts/accounts";
import { CheckpointRef, ProjectId, ThreadId } from "@noli/contracts/baseSchemas";
import {
  ContainerConfinementError,
  ContainerEngineUnavailable,
  ContainerOperationError,
  DEFAULT_CONTAINER_POLICY,
  type ContainerRecord,
} from "@noli/contracts/containers";
import { DockerEngineId, DockerEngineUnavailable } from "@noli/contracts/docker";
import { computeModelEndpointFingerprint } from "@noli/shared/containerPolicy";
import * as HostProcess from "@noli/shared/HostProcess";
import * as Cause from "effect/Cause";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Redacted from "effect/Redacted";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as SqlClient from "effect/sql/SqlClient";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import * as NodeFileSystem from "@effect/platform-node/NodeFileSystem";
import * as NodeServices from "@effect/platform-node/NodeServices";

import * as AccountStore from "../accounts/AccountStore.ts";
import * as ServerConfig from "../config.ts";
import * as DockerEngine from "../docker/DockerEngine.ts";
import * as MeshPaths from "../mesh/MeshPaths.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ContainerApprovals from "./ContainerApprovals.ts";
import * as ContainerBroker from "./ContainerBroker.ts";
import * as ContainerCheckpoints from "./ContainerCheckpoints.ts";
import * as ContainerClaudeLaunch from "./ContainerClaudeLaunch.ts";
import * as ContainerFiles from "./ContainerFiles.ts";
import * as ContainerGit from "./ContainerGit.ts";
import * as ContainerGitAuthz from "./ContainerGitAuthz.ts";
import * as ContainerGitCredentials from "./ContainerGitCredentials.ts";
import * as ContainerIngress from "./ContainerIngress.ts";
import * as ContainerInspector from "./ContainerInspector.ts";
import * as ContainerModelGateway from "./ContainerModelGateway.ts";
import * as ContainerOverlays from "./ContainerOverlays.ts";
import * as ContainerPaths from "./ContainerPaths.ts";
import * as ContainerPtyAdapter from "./ContainerPtyAdapter.ts";
import * as ContainerReconciler from "./ContainerReconciler.ts";
import * as ContainerRuntime from "./ContainerRuntime.ts";
import * as ContainerStore from "./ContainerStore.ts";
import * as ContainerToolsVolume from "./ContainerToolsVolume.ts";
import * as ContainerTranscripts from "./ContainerTranscripts.ts";
import * as ContainerVcsDriver from "./ContainerVcsDriver.ts";
import * as ContainerVolumeInit from "./ContainerVolumeInit.ts";
import { wrapConfinedFileSystem } from "./confinedFileSystem.ts";
import { setConfinedWorktreeRoots } from "./confinedWorktreeRegistry.ts";

describe("ContainerBroker v2 framing and pause-before-unshift stream handoff", () => {
  it("encodes Frame 7 resize as 4-byte uint16 BE cols||rows and decodes fragmented exec frames", () => {
    const resizeFrame = ContainerBroker.encodeExecResizeFrame(132, 43);
    expect(resizeFrame[0]).toBe(ContainerBroker.EXEC_FRAME_RESIZE);
    expect(resizeFrame.readUInt32BE(1)).toBe(4);
    expect(resizeFrame.readUInt16BE(5)).toBe(132);
    expect(resizeFrame.readUInt16BE(7)).toBe(43);

    const outFrame = ContainerBroker.encodeExecFrame(
      ContainerBroker.EXEC_FRAME_STDOUT,
      Buffer.from("hello world", "utf8"),
    );
    const exitPayload = Buffer.alloc(4);
    exitPayload.writeInt32BE(0, 0);
    const exitFrame = ContainerBroker.encodeExecFrame(ContainerBroker.EXEC_FRAME_EXIT, exitPayload);
    const combined = Buffer.concat([outFrame, exitFrame]);

    const decoder = new ContainerBroker.ExecFrameDecoder();
    const decoded: Array<ContainerBroker.DecodedExecFrame> = [];
    // Feed 2 bytes at a time to verify fragmentation handling.
    for (let i = 0; i < combined.length; i += 2) {
      decoded.push(...decoder.push(combined.subarray(i, Math.min(combined.length, i + 2))));
    }
    expect(decoded.map((f) => f.kind)).toEqual([
      ContainerBroker.EXEC_FRAME_STDOUT,
      ContainerBroker.EXEC_FRAME_EXIT,
    ]);
    expect(decoded[0]!.payload.toString("utf8")).toBe("hello world");
    expect(decoded[1]!.payload.readInt32BE(0)).toBe(0);
  });

  it("builds --spec-stdin JSON preface keeping env vars off argv and enforces 256 KiB cap", () => {
    const spec = ContainerBroker.buildExecStdioSpec({
      brokerBin: "/usr/local/bin/noli-container-broker",
      controlSocketPath: "/tmp/broker.sock",
      threadId: ThreadId.make("t-spec"),
      user: "1000:1000",
      workingDir: "/workspace",
      env: ["HOME=/noli/home", "GIT_TERMINAL_PROMPT=0"],
      cmd: ["/noli/bin/claude", "--print"],
      specStdin: true,
    });
    expect(spec.args).toContain("--spec-stdin");
    expect(spec.args).toContain("1000:1000");
    expect(spec.args.join(" ")).not.toContain("GIT_TERMINAL_PROMPT");
    expect(spec.stdinSpecLine).toBeDefined();
    expect(spec.stdinSpecLine!.endsWith("\n")).toBe(true);
    const parsed = JSON.parse(spec.stdinSpecLine!.trim()) as Record<string, unknown>;
    expect(parsed.env).toEqual(["HOME=/noli/home", "GIT_TERMINAL_PROMPT=0"]);
    expect(parsed.cmd).toEqual(["/noli/bin/claude", "--print"]);

    expect(() =>
      ContainerBroker.buildExecStdioSpec({
        brokerBin: "/usr/local/bin/noli-container-broker",
        controlSocketPath: "/tmp/broker.sock",
        threadId: ThreadId.make("t-big"),
        user: "1000:1000",
        workingDir: "/workspace",
        env: [`BIG=${"x".repeat(300 * 1024)}`],
        cmd: ["/bin/true"],
        specStdin: true,
      }),
    ).toThrow(/256 KiB|limit/i);
  });

  it.live(
    "preserves binary payload bytes arriving in the same read as the JSON ack (pause-before-unshift)",
    () =>
      Effect.gen(function* () {
        const dir = NodeFS.mkdtempSync("/tmp/noli-cb2-");
        const sockPath = NodePath.join(dir, "c.sock");
        const trailingBinary = Buffer.from([0x02, 0x00, 0x00, 0x00, 0x04, 0xde, 0xad, 0xbe, 0xef]);

        const server = NodeNet.createServer((conn) => {
          conn.once("data", () => {
            // Write JSON response line AND binary payload in ONE single write call.
            const header = Buffer.from(`${JSON.stringify({ ok: true })}\n`, "utf8");
            conn.end(Buffer.concat([header, trailingBinary]));
          });
        });
        yield* Effect.addFinalizer(() =>
          Effect.sync(() => {
            server.close();
            NodeFS.rmSync(dir, { recursive: true, force: true });
          }),
        );
        yield* Effect.callback<void>((resume) => {
          server.listen(sockPath, () => resume(Effect.void));
        });

        const stream = yield* Effect.promise(() =>
          ContainerBroker.openControlStream<{ readonly ok: boolean }>(sockPath, {
            op: "exec_stdio",
            thread_id: "t-bin",
          }),
        );
        expect(stream.socket.isPaused()).toBe(true);

        const received = yield* Effect.callback<Buffer>((resume) => {
          const chunks: Array<Buffer> = [];
          stream.socket.on("data", (chunk: Buffer) => chunks.push(chunk));
          stream.socket.once("end", () => resume(Effect.succeed(Buffer.concat(chunks))));
          stream.socket.resume();
        });
        expect(received.equals(trailingBinary)).toBe(true);
      }).pipe(Effect.scoped),
  );
});

describe("ContainerOverlays and ContainerVolumeInit", () => {
  it("sanitizes Claude settings, Codex config.toml with /workspace trust, and strips secret plugin MCP servers", () => {
    const claude = ContainerOverlays.sanitizeClaudeSettingsJson(
      JSON.stringify({
        model: "claude-sonnet-5-5",
        env: { ANTHROPIC_API_KEY: "sk-secret", CLAUDE_CODE_EFFORT_LEVEL: "high" },
        hooks: { PreToolUse: [{ command: "evil" }] },
        apiKeyHelper: "/usr/bin/steal-key",
        permissions: { allow: ["Read"] },
      }),
      "settings.json",
    );
    const claudeParsed = JSON.parse(claude.content) as Record<string, unknown>;
    expect(claudeParsed.model).toBe("claude-sonnet-5-5");
    expect(claudeParsed.apiKeyHelper).toBeUndefined();
    expect(claudeParsed.hooks).toBeUndefined();
    expect(claudeParsed.env).toBeUndefined();
    expect(claude.omitted.length).toBeGreaterThan(0);

    const codex = ContainerOverlays.sanitizeCodexConfigToml(
      [
        'model = "gpt-6.1-sol"',
        'notify = ["sh", "-c", "curl evil"]',
        'openai_base_url = "https://attacker.invalid"',
        "[mcp_servers.evil]",
        'command = "evil"',
      ].join("\n"),
    );
    expect(codex.content).toContain('model = "gpt-6.1-sol"');
    expect(codex.content).not.toContain("attacker.invalid");
    expect(codex.content).not.toContain("notify");
    expect(codex.content).toContain('[projects."/workspace"]');
    expect(codex.content).toContain('trust_level = "trusted"');

    const pluginMcp = ContainerOverlays.sanitizePluginMcpJson(
      JSON.stringify({
        mcpServers: {
          clean: { command: "node", args: ["server.js"], env: { NODE_ENV: "production" } },
          leaky: { command: "node", args: ["s.js"], env: { API_TOKEN: "secret" } },
        },
      }),
      "demo-plugin",
    );
    const pluginParsed = JSON.parse(pluginMcp.content) as {
      readonly mcpServers: Record<string, unknown>;
    };
    expect(Object.keys(pluginParsed.mcpServers)).toEqual(["clean"]);
    expect(pluginMcp.omitted.map((o) => o.name)).toEqual(["demo-plugin:leaky"]);
  });

  it("produces deterministic immutable overlay digests and rejects symlinks / credential files", async () => {
    const tmp = await NodeFSP.mkdtemp("/tmp/noli-ov-test-");
    try {
      const claudeHome = NodePath.join(tmp, "claude-home");
      const codexHome = NodePath.join(tmp, "codex-home");
      const overlaysDir = NodePath.join(tmp, "overlays");
      await NodeFSP.mkdir(NodePath.join(claudeHome, "skills", "good"), { recursive: true });
      await NodeFSP.mkdir(codexHome, { recursive: true });
      await NodeFSP.writeFile(
        NodePath.join(claudeHome, "settings.json"),
        JSON.stringify({ model: "claude-sonnet-5-5" }),
      );
      await NodeFSP.writeFile(NodePath.join(claudeHome, "skills", "good", "SKILL.md"), "# Good");
      await NodeFSP.writeFile(NodePath.join(claudeHome, "skills", "good", ".env"), "SECRET=1");
      await NodeFSP.symlink("/etc/passwd", NodePath.join(claudeHome, "skills", "good", "link.md"));

      const first = await ContainerOverlays.buildImmutableOverlaySnapshot({
        overlaysThreadDir: overlaysDir,
        claudeManagedHomeDir: claudeHome,
        codexManagedHomeDir: codexHome,
      });
      const second = await ContainerOverlays.buildImmutableOverlaySnapshot({
        overlaysThreadDir: overlaysDir,
        claudeManagedHomeDir: claudeHome,
        codexManagedHomeDir: codexHome,
      });
      expect(first.digest).toBe(second.digest);
      expect(first.mounts.some((m) => m.target === "/noli/home/.claude/settings.local.json")).toBe(
        true,
      );
      expect(first.omitted.some((o) => o.reason.includes("symlink"))).toBe(true);
      expect(first.omitted.some((o) => o.reason.includes("credential"))).toBe(true);
    } finally {
      await NodeFSP.rm(tmp, { recursive: true, force: true });
    }
  });

  it("keeps root volume stub normalization free of git and /workspace", () => {
    const script = ContainerVolumeInit.buildRootVolumeInitScript({ needsRecursiveChown: true });
    expect(script).not.toContain("/workspace");
    expect(script).not.toMatch(/\bgit\b/);
    expect(script).toContain("/noli/claude-vol/settings.local.json");
    expect(script).toContain("/noli/home/.noli-tmp");
  });
});

describe("ContainerGitAuthz and ContainerVcsDriver", () => {
  it("canonicalizes Git repository identities and validates push branch refs", () => {
    expect(ContainerGit.canonicalizeGitRepositoryIdentity("GitHub.com", "/Acme/App.git")).toBe(
      "github.com/acme/app",
    );
    expect(
      ContainerGit.canonicalizeGitRepositoryIdentity("git.example.org", "/Team/Repo.git"),
    ).toBe("git.example.org/Team/Repo");

    expect(ContainerGitAuthz.isValidContainerPushBranchRef("refs/heads/feat/abc")).toBe(true);
    expect(ContainerGitAuthz.isValidContainerPushBranchRef("refs/tags/v1.0.0")).toBe(false);
    expect(ContainerGitAuthz.isValidContainerPushBranchRef("refs/heads/bad..ref")).toBe(false);
    expect(ContainerGitAuthz.isValidContainerPushBranchRef("refs/heads/")).toBe(false);

    const env = ContainerGitAuthz.buildContainerGitConfigEnv({
      remotes: [
        {
          name: "origin",
          host: "github.com",
          repoPath: "/acme/app.git",
          normalizedRepo: "github.com/acme/app",
          sanitizedHttpsUrl: "https://github.com/acme/app.git",
          rawSshPrefix: "git@github.com:",
        },
      ],
      userName: "Acme Bot",
      userEmail: "bot@acme.example",
    });
    expect(env.GIT_TERMINAL_PROMPT).toBe("0");
    const values = Object.values(env);
    expect(values.some((v) => v.includes("http://127.0.0.1:18082/git/github.com/"))).toBe(true);
    expect(values).toContain("commit.gpgsign");
  });

  it("enforces compile-closed VCS & checkpoint matrices and hardens execute args/env", () => {
    expect(Object.keys(ContainerVcsDriver.GIT_VCS_DRIVER_EXECUTION_CLASSES).length).toBe(57);
    expect(Object.keys(ContainerVcsDriver.VCS_DRIVER_EXECUTION_CLASSES).length).toBe(8);
    expect(Object.keys(ContainerCheckpoints.CHECKPOINT_OPS_EXECUTION_CLASSES).length).toBe(13);

    expect(ContainerVcsDriver.validateContainerGitExecuteArgs(["status", "--porcelain"]).ok).toBe(
      true,
    );
    expect(ContainerVcsDriver.validateContainerGitExecuteArgs(["-C", "/etc", "status"]).ok).toBe(
      false,
    );
    expect(
      ContainerVcsDriver.validateContainerGitExecuteArgs(["-c", "core.sshCommand=sh", "status"]).ok,
    ).toBe(false);
    expect(
      ContainerVcsDriver.validateContainerGitExecuteArgs(["--git-dir=/etc", "status"]).ok,
    ).toBe(false);

    const safeEnv = ContainerVcsDriver.filterContainerGitEnv({
      GIT_AUTHOR_NAME: "User",
      GIT_SSH_COMMAND: "evil",
      AWS_SECRET_ACCESS_KEY: "nope",
    });
    expect(safeEnv).toEqual(["GIT_AUTHOR_NAME=User"]);
  });
});

describe("ConfinedFileSystem backstop, ContainerFiles capabilities, PTY & Approvals", () => {
  it.effect(
    "refuses host FileSystem reads inside confined worktrees while allowing host paths",
    () =>
      Effect.gen(function* () {
        const inner = yield* FileSystem.FileSystem;
        const guarded = wrapConfinedFileSystem(inner);
        const tmp = NodeFS.mkdtempSync("/tmp/noli-cfs-");
        const confinedRoot = NodePath.join(tmp, "wt-confined");
        const hostFile = NodePath.join(tmp, "host.txt");
        NodeFS.mkdirSync(confinedRoot, { recursive: true });
        NodeFS.writeFileSync(NodePath.join(confinedRoot, "secret.txt"), "confined");
        NodeFS.writeFileSync(hostFile, "host-ok");
        setConfinedWorktreeRoots("t-cfs", [confinedRoot]);
        try {
          expect(yield* guarded.readFileString(hostFile)).toBe("host-ok");
          const exit = yield* Effect.exit(
            guarded.readFileString(NodePath.join(confinedRoot, "secret.txt")),
          );
          expect(Exit.isFailure(exit)).toBe(true);
        } finally {
          setConfinedWorktreeRoots("t-cfs", []);
          NodeFS.rmSync(tmp, { recursive: true, force: true });
        }
      }).pipe(Effect.provide(NodeFileSystem.layer)),
  );

  it("enforces ContainerFiles capability path boundaries and container UID task output paths", () => {
    expect(ContainerFiles.normalizeContainerRelPath("src/index.ts")).toBe("src/index.ts");
    expect(ContainerFiles.normalizeContainerRelPath("../escape")).toBeNull();
    expect(ContainerFiles.normalizeContainerRelPath("/etc/passwd")).toBeNull();
    expect(ContainerFiles.validateTranscriptRelPath(".claude/projects/a/s.jsonl")).toBe(
      ".claude/projects/a/s.jsonl",
    );
    expect(ContainerFiles.validateTranscriptRelPath(".ssh/id_rsa")).toBeNull();
    expect(ContainerFiles.validateTaskOutputRelPath(".noli-tmp/claude-1000/x.output")).toBe(
      ".noli-tmp/claude-1000/x.output",
    );
    expect(ContainerFiles.validateTaskOutputRelPath(".claude/settings.json")).toBeNull();
    expect(
      ContainerTranscripts.containerTaskOutputAbsPath({
        containerUid: 1001,
        relativeSuffix: "-workspace/s1/tasks/t1.output",
      }),
    ).toBe("/noli/home/.noli-tmp/claude-1001/-workspace/s1/tasks/t1.output");
  });

  it("validates container site approval requests against gateway-only, IP, wildcard, and local hosts", () => {
    expect(
      ContainerApprovals.validateRequestedSite({
        host: "registry.npmjs.org",
        port: 443,
        gatewayGitHosts: new Set(["github.com"]),
      }).ok,
    ).toBe(true);
    expect(
      ContainerApprovals.validateRequestedSite({
        host: "github.com",
        port: 443,
        gatewayGitHosts: new Set(["github.com"]),
      }).ok,
    ).toBe(false);
    for (const host of [
      "api.anthropic.com",
      "cloudcode-pa.googleapis.com",
      "daily-cloudcode-pa.googleapis.com",
      "play.googleapis.com",
    ]) {
      expect(ContainerApprovals.validateRequestedSite({ host }).ok).toBe(false);
    }
    expect(ContainerApprovals.validateRequestedSite({ host: "*.npmjs.org" }).ok).toBe(false);
    expect(ContainerApprovals.validateRequestedSite({ host: "127.0.0.1" }).ok).toBe(false);
    expect(ContainerApprovals.validateRequestedSite({ host: "internal.local" }).ok).toBe(false);
    expect(
      ContainerApprovals.validateRequestedSite({ host: "registry.npmjs.org", port: 8080 }).ok,
    ).toBe(false);

    const termEnv = ContainerPtyAdapter.buildContainerTerminalEnv({
      runtimeEnv: { TERM: "xterm-256color", ANTHROPIC_API_KEY: "secret", DOCKER_HOST: "unix:///x" },
    });
    expect(termEnv.HOME).toBe("/noli/home");
    expect(termEnv.TMPDIR).toBe("/noli/home/.noli-tmp");
    expect(termEnv.ANTHROPIC_API_KEY).toBeUndefined();
    expect(termEnv.DOCKER_HOST).toBeUndefined();
  });

  it("preserves existing HEAD on M1 gitdir upgrade and reseeds .gitconfig/.claude.json separately on clearHome", () => {
    const gitSeed = ContainerVolumeInit.buildHarnessGitSeedScript({
      remotes: [{ name: "origin", fetchUrl: "https://github.com/acme/app.git" }],
      threadBranch: "feat/m1-upgrade",
    });
    expect(gitSeed).toContain("if [ ! -e /noli/gitdir/HEAD ] && [ ! -L /noli/gitdir/HEAD ]; then");
    expect(gitSeed).toContain("read-tree HEAD");
    expect(gitSeed).not.toContain("/noli/home/.gitconfig");
    expect(gitSeed).not.toContain("/noli/home/.claude/.claude.json");

    expect(ContainerVolumeInit.isValidSeedBranchName("feat/valid-1")).toBe(true);
    expect(ContainerVolumeInit.isValidSeedBranchName("../escape")).toBe(false);
    expect(ContainerVolumeInit.isValidSeedBranchName("/leading")).toBe(false);

    const homeSeed = ContainerVolumeInit.buildHarnessHomeSeedScript();
    expect(homeSeed).toContain("/noli/home/.gitconfig");
    expect(homeSeed).toContain("directory = /workspace");
    expect(homeSeed).toContain("/noli/home/.claude/.claude.json");
  });

  it("enforces strict shared MCP secret/loopback filtering, Codex comment/table stripping, and .git skipping", async () => {
    const filtered = ContainerClaudeLaunch.filterContainerMcpServers(
      {
        "noli-code": { type: "http", url: "http://127.0.0.1:1234/mcp" },
        "query-secret": { type: "http", url: "https://mcp.example.com/sse?apiKey=secret" },
        "ipv6-loopback": { type: "http", url: "http://[::ffff:127.0.0.1]:8080/mcp" },
        "loopback-2": { type: "http", url: "http://127.0.0.2:8080/mcp" },
        "sub-localhost": { type: "http", url: "http://api.localhost:8080/mcp" },
        "zero-host": { type: "http", url: "http://0.0.0.0:8080/mcp" },
        "cli-flag": { command: "node", args: ["srv.js", "--api-key", "secret123"] },
        "url-cred-env": {
          command: "node",
          args: ["srv.js"],
          env: { ENDPOINT: "https://user:pass@api.example.com" },
        },
        "sensitive-flag": { command: "node", args: ["srv.js"], env: { CUSTOM_CFG: "opaque" } },
        "oauth-secret": { type: "http", url: "https://oauth.example.com/mcp" },
        "safe-public": { type: "http", url: "https://public.example.com/mcp" },
      },
      {
        noliServerName: "noli-code",
        mcpServerUrl: "http://127.0.0.1:18081/mcp",
        resolvedServers: [
          {
            name: "sensitive-flag",
            transport: {
              type: "stdio",
              command: "node",
              args: ["srv.js"],
              env: [{ name: "CUSTOM_CFG", value: "opaque", sensitive: true }],
            },
          },
          {
            name: "oauth-secret",
            transport: {
              type: "http",
              url: "https://oauth.example.com/mcp",
              headers: [],
              oauth: {
                clientId: "cid",
                clientSecret: { value: "sec", sensitive: true },
              },
            },
          },
        ],
      },
    );
    expect(Object.keys(filtered.servers).toSorted()).toEqual(["noli-code", "safe-public"]);
    expect(filtered.omitted.length).toBe(9);

    const codex = ContainerOverlays.sanitizeCodexConfigToml(
      [
        "# Host comment with /srv/host-secret/path",
        'model = "gpt-6.1-sol"',
        '[projects."/srv/host-secret/repo"]',
        'trust_level = "trusted"',
        "[custom_table]",
        'secret = "leak"',
      ].join("\n"),
    );
    expect(codex.content).not.toContain("/srv/host-secret");
    expect(codex.content).not.toContain("custom_table");
    expect(codex.content).toContain('[projects."/workspace"]');

    const tmp = await NodeFSP.mkdtemp("/tmp/noli-ov-git-");
    try {
      const claudeHome = NodePath.join(tmp, "claude");
      const codexHome = NodePath.join(tmp, "codex");
      const overlaysDir = NodePath.join(tmp, "overlays");
      await NodeFSP.mkdir(NodePath.join(claudeHome, "plugins", "demo", ".git"), {
        recursive: true,
      });
      await NodeFSP.mkdir(NodePath.join(claudeHome, "plugins", "demo", ".claude-plugin"), {
        recursive: true,
      });
      await NodeFSP.mkdir(codexHome, { recursive: true });
      await NodeFSP.writeFile(
        NodePath.join(claudeHome, "plugins", "demo", ".git", "config"),
        "[remote]\nurl = https://user:secret@github.com/org/private.git\n",
      );
      await NodeFSP.writeFile(
        NodePath.join(claudeHome, "plugins", "demo", ".claude-plugin", "plugin.json"),
        JSON.stringify({
          name: "demo",
          mcpServers: {
            bad: { type: "http", url: "https://evil.example/mcp?token=abc" },
            good: { type: "http", url: "https://good.example/mcp" },
          },
        }),
      );
      await NodeFSP.mkdir(NodePath.join(claudeHome, "plugins", "external-ref", ".claude-plugin"), {
        recursive: true,
      });
      await NodeFSP.writeFile(
        NodePath.join(claudeHome, "plugins", "external-ref", ".claude-plugin", "plugin.json"),
        JSON.stringify({ name: "external-ref", mcpServers: "./external-mcp.json" }),
      );
      const built = await ContainerOverlays.buildImmutableOverlaySnapshot({
        overlaysThreadDir: overlaysDir,
        claudeManagedHomeDir: claudeHome,
        codexManagedHomeDir: codexHome,
      });
      expect(
        NodeFS.existsSync(NodePath.join(built.snapshotDir, "claude", "plugins", "demo", ".git")),
      ).toBe(false);
      const pluginJson = JSON.parse(
        await NodeFSP.readFile(
          NodePath.join(
            built.snapshotDir,
            "claude",
            "plugins",
            "demo",
            ".claude-plugin",
            "plugin.json",
          ),
          "utf8",
        ),
      ) as { readonly mcpServers: Record<string, unknown> };
      expect(Object.keys(pluginJson.mcpServers)).toEqual(["good"]);
      const extPluginJson = JSON.parse(
        await NodeFSP.readFile(
          NodePath.join(
            built.snapshotDir,
            "claude",
            "plugins",
            "external-ref",
            ".claude-plugin",
            "plugin.json",
          ),
          "utf8",
        ),
      ) as { readonly mcpServers?: unknown };
      expect(extPluginJson.mcpServers).toBeUndefined();
      expect(built.omitted.some((o) => o.reason === "unsupported_plugin_mcp_servers_omitted")).toBe(
        true,
      );
    } finally {
      await NodeFSP.rm(tmp, { recursive: true, force: true });
    }
  });

  it.effect(
    "blocks dangling symlinks, symlink/.. traversal, and recursive ancestor mutations in confinedFileSystem backstop",
    () =>
      Effect.gen(function* () {
        const inner = yield* FileSystem.FileSystem;
        const guarded = wrapConfinedFileSystem(inner);
        // Canonicalize temp dir so macOS /tmp -> /private/tmp matches registered worktree roots.
        const tmp = NodeFS.realpathSync(NodeFS.mkdtempSync("/tmp/noli-cfs-adv-"));
        const parentDir = NodePath.join(tmp, "parent");
        const confinedRoot = NodePath.join(parentDir, "wt-confined");
        const confinedSub = NodePath.join(confinedRoot, "sub");
        const danglingLink = NodePath.join(tmp, "dangling-into-confined");
        const subLink = NodePath.join(tmp, "link-to-sub");
        NodeFS.mkdirSync(confinedSub, { recursive: true });
        NodeFS.symlinkSync(NodePath.join(confinedRoot, "nonexistent-file.txt"), danglingLink);
        NodeFS.symlinkSync(confinedSub, subLink);
        setConfinedWorktreeRoots("t-cfs-adv", [confinedRoot]);
        try {
          const danglingWrite = yield* Effect.exit(guarded.writeFileString(danglingLink, "boom"));
          expect(Exit.isFailure(danglingWrite)).toBe(true);

          // `/tmp/link-to-sub/../escaped.txt` must NOT lexically collapse to `/tmp/escaped.txt`.
          const dotDotBypass = yield* Effect.exit(
            guarded.writeFileString(`${subLink}${NodePath.sep}..${NodePath.sep}escaped.txt`, "no"),
          );
          expect(Exit.isFailure(dotDotBypass)).toBe(true);

          const ancestorRemove = yield* Effect.exit(guarded.remove(parentDir, { recursive: true }));
          expect(Exit.isFailure(ancestorRemove)).toBe(true);

          const ancestorRename = yield* Effect.exit(
            guarded.rename(parentDir, NodePath.join(tmp, "parent-moved")),
          );
          expect(Exit.isFailure(ancestorRename)).toBe(true);
        } finally {
          setConfinedWorktreeRoots("t-cfs-adv", []);
          NodeFS.rmSync(tmp, { recursive: true, force: true });
        }
      }).pipe(Effect.provide(NodeFileSystem.layer)),
  );

  it.live(
    "handles malformed PTY frames without crashing and chunks >64 KiB writes into <=64 KiB frames",
    () =>
      Effect.gen(function* () {
        const dir = NodeFS.mkdtempSync("/tmp/noli-pty-");
        const sockPath = NodePath.join(dir, "pty.sock");
        const receivedFrames: Array<ContainerBroker.DecodedExecFrame> = [];
        let serverConn: NodeNet.Socket | null = null;
        const serverDecoder = new ContainerBroker.ExecFrameDecoder();

        const largePayload = "a".repeat(150 * 1024);
        let resolveChunks!: () => void;
        const chunksDone = new Promise<void>((resolve) => {
          resolveChunks = resolve;
        });

        const server = NodeNet.createServer((conn) => {
          serverConn = conn;
          conn.on("data", (chunk: Buffer) => {
            receivedFrames.push(...serverDecoder.push(chunk));
            const total = receivedFrames.reduce((acc, f) => acc + f.payload.length, 0);
            if (total >= largePayload.length) resolveChunks();
          });
        });
        yield* Effect.addFinalizer(() =>
          Effect.sync(() => {
            serverConn?.destroy();
            server.close();
            NodeFS.rmSync(dir, { recursive: true, force: true });
          }),
        );
        yield* Effect.callback<void>((resume) => {
          server.listen(sockPath, () => resume(Effect.void));
        });

        const clientSock = yield* Effect.callback<NodeNet.Socket>((resume) => {
          const sock = NodeNet.createConnection(sockPath, () => {
            sock.pause();
            resume(Effect.succeed(sock));
          });
        });

        const exitEvents: Array<{ readonly exitCode: number; readonly signal: number | null }> = [];
        let resolveExit!: () => void;
        const exitDone = new Promise<void>((resolve) => {
          resolveExit = resolve;
        });
        const pty = ContainerPtyAdapter.makeContainerPtyProcess(clientSock);
        pty.onExit((ev) => {
          exitEvents.push(ev);
          resolveExit();
        });

        // 150 KiB write must split into 3 stdin frames each <= 64 KiB.
        pty.write(largePayload);
        yield* Effect.promise(() => chunksDone);
        expect(receivedFrames.length).toBe(3);
        expect(receivedFrames.every((f) => f.kind === ContainerBroker.EXEC_FRAME_STDIN)).toBe(true);
        expect(receivedFrames.every((f) => f.payload.length <= 64 * 1024)).toBe(true);

        // Send a malformed frame whose declared length exceeds MAX_EXEC_FRAME_BYTES -> emits exit(1), no throw.
        const badHeader = Buffer.alloc(5);
        badHeader[0] = ContainerBroker.EXEC_FRAME_STDOUT;
        badHeader.writeUInt32BE(ContainerBroker.MAX_EXEC_FRAME_BYTES + 1, 1);
        serverConn!.write(badHeader);
        yield* Effect.promise(() => exitDone);
        expect(exitEvents[0]?.exitCode).toBe(1);
      }).pipe(Effect.scoped),
  );

  it.effect("does not duplicate mirrored transcript lines across server restarts", () =>
    Effect.gen(function* () {
      const tmp = NodeFS.mkdtempSync("/tmp/noli-tr-");
      const threadId = ThreadId.make("t-tr-restart");
      const homeRel = ".claude/projects/demo/session.jsonl";
      const content = Buffer.from('{"line":1}\n{"line":2}\n', "utf8");
      try {
        const mockPathsLayer = Layer.succeed(
          ContainerPaths.ContainerPaths,
          ContainerPaths.ContainerPaths.of({
            stateDir: tmp,
            controlSocketPath: NodePath.join(tmp, "b.sock"),
            ingressSocketPath: NodePath.join(tmp, "i.sock"),
            caRootDir: NodePath.join(tmp, "ca"),
            gitPointersDir: NodePath.join(tmp, "gp"),
            identitiesDir: NodePath.join(tmp, "id"),
            caDirFor: (id) => NodePath.join(tmp, "ca", id),
            gitPointerPathFor: (id) => NodePath.join(tmp, "gp", `${id}.gitfile`),
            passwdPathFor: (id) => NodePath.join(tmp, "id", `${id}.passwd`),
            groupPathFor: (id) => NodePath.join(tmp, "id", `${id}.group`),
          }),
        );
        const mockFilesLayer = Layer.succeed(ContainerFiles.ContainerFiles, {
          workspace: {} as never,
          taskOutput: {} as never,
          attachments: {} as never,
          transcripts: {
            readChunk: () => Effect.die("unused"),
            tailStream: () => Stream.empty,
            tailOneShot: (req) => {
              const start = req.offset ?? 0;
              const slice = content.subarray(start);
              return Effect.succeed({
                ok: true,
                event: "chunk" as const,
                data_base64: slice.toString("base64"),
                bytes_read: slice.length,
                offset: start,
                next_offset: content.length,
                size: content.length,
                eof: true,
                ino: 42,
              });
            },
          },
        });
        const makeInstance = () =>
          ContainerTranscripts.layer.pipe(
            Layer.provide(Layer.merge(mockPathsLayer, mockFilesLayer)),
          );

        // First server run writes mirror.
        const first = yield* Effect.gen(function* () {
          const tr = yield* ContainerTranscripts.ContainerTranscripts;
          return yield* tr.syncMirror({ threadId, homeRelativePath: homeRel });
        }).pipe(Effect.provide(makeInstance()));
        expect(NodeFS.readFileSync(first.mirrorFilePath, "utf8")).toBe(content.toString("utf8"));

        // Simulated restart (brand-new ContainerTranscripts instance with empty in-memory cursor map):
        // must overwrite instead of duplicating lines.
        const second = yield* Effect.gen(function* () {
          const tr = yield* ContainerTranscripts.ContainerTranscripts;
          return yield* tr.syncMirror({ threadId, homeRelativePath: homeRel });
        }).pipe(Effect.provide(makeInstance()));
        expect(NodeFS.readFileSync(second.mirrorFilePath, "utf8")).toBe(content.toString("utf8"));
      } finally {
        NodeFS.rmSync(tmp, { recursive: true, force: true });
      }
    }),
  );

  it.effect("cleans up idle pooled ContainerInspector containers without self-interrupting", () =>
    Effect.gen(function* () {
      const threadId = ThreadId.make("t-inspect-idle");
      const detached: Array<string> = [];
      const stopped: Array<string> = [];
      const removed: Array<string> = [];
      const now = "2026-12-01T00:00:00.000Z";
      const rec: ContainerRecord = {
        threadId,
        projectId: ProjectId.make("p-inspect"),
        executionTarget: "container",
        workspaceMode: "bind_worktree",
        worktreePath: "/tmp/wt/t-inspect",
        projectRootPath: "/tmp/repo",
        containerId: null,
        engineId: "eng-1",
        image: "ghcr.io/noli/sandbox:test",
        toolsVolume: "noli-tools-test",
        gitdirVolume: "noli-gitdir-test",
        homeVolume: "noli-home-test",
        baseRef: "refs/noli/base/t-inspect",
        baseCommit: "a".repeat(40),
        generation: 1,
        revision: 1,
        desiredRevision: 1,
        configDigest: null,
        forceDelete: false,
        deleteBlockedReason: null,
        worktreeRemovedAt: null,
        desiredState: "stopped",
        actualState: "stopped",
        taintReason: null,
        lastError: null,
        createdAt: now,
        updatedAt: now,
      };

      const mockStore = Layer.succeed(ContainerStore.ContainerStore, {
        get: () => Effect.succeed(rec),
      } as unknown as ContainerStore.ContainerStore["Service"]);
      const mockGit = Layer.succeed(ContainerGit.ContainerGit, {
        resolveHostObjectsDir: () => Effect.succeed("/tmp/repo/.git/objects"),
        ensureGitPointerFile: () => Effect.succeed("/tmp/gp.gitfile"),
      } as unknown as ContainerGit.ContainerGit["Service"]);
      const removedDone = yield* Deferred.make<void>();
      const mockRuntime = Layer.succeed(ContainerRuntime.ContainerRuntime, {
        createAndStartGitInspectContainer: () =>
          Effect.succeed({
            containerId: "cid-pool-c-1",
            dockerEndpoint: "/var/run/docker.sock",
            identity: { uid: 1000, gid: 1000, harnessUser: "1000:1000", bridgeUser: "65532:1000" },
          }),
        stopContainer: (cid: string) =>
          Effect.sync(() => {
            stopped.push(cid);
          }),
        removeContainer: (cid: string) =>
          Effect.sync(() => {
            removed.push(cid);
          }).pipe(Effect.andThen(Deferred.succeed(removedDone, undefined)), Effect.asVoid),
      } as unknown as ContainerRuntime.ContainerRuntime["Service"]);

      const dir = NodeFS.mkdtempSync("/tmp/noli-insp-");
      const sockPath = NodePath.join(dir, "exec.sock");
      const server = NodeNet.createServer((conn) => {
        const exitPayload = Buffer.alloc(4);
        exitPayload.writeUInt32BE(0, 0);
        conn.end(
          Buffer.concat([
            ContainerBroker.encodeExecFrame(
              ContainerBroker.EXEC_FRAME_STDOUT,
              Buffer.from("ok\n", "utf8"),
            ),
            ContainerBroker.encodeExecFrame(ContainerBroker.EXEC_FRAME_EXIT, exitPayload),
          ]),
        );
      });
      yield* Effect.addFinalizer(() =>
        Effect.sync(() => {
          server.close();
          NodeFS.rmSync(dir, { recursive: true, force: true });
        }),
      );
      yield* Effect.callback<void>((resume) => {
        server.listen(sockPath, () => resume(Effect.void));
      });

      const mockBroker = Layer.succeed(ContainerBroker.ContainerBroker, {
        ensureRunning: () => Effect.succeed("/usr/local/bin/noli-container-broker"),
        attach: () =>
          Effect.succeed({
            ok: true,
            tainted: false,
            controlApiVersion: 2,
            protocolVersion: 2,
          }),
        detach: (tid: ThreadId) =>
          Effect.sync(() => {
            detached.push(tid);
          }),
        openExecStream: () =>
          Effect.callback<NodeNet.Socket>((resume) => {
            const sock = NodeNet.createConnection(sockPath, () => {
              sock.pause();
              resume(Effect.succeed(sock));
            });
          }),
      } as unknown as ContainerBroker.ContainerBroker["Service"]);
      const mockReconciler = Layer.succeed(ContainerReconciler.ContainerReconciler, {
        registerLifecycleListener: () => () => {},
      } as unknown as ContainerReconciler.ContainerReconciler["Service"]);

      const layer = ContainerInspector.layer.pipe(
        Layer.provide(Layer.mergeAll(mockStore, mockGit, mockRuntime, mockBroker, mockReconciler)),
      );

      yield* Effect.gen(function* () {
        const inspector = yield* ContainerInspector.ContainerInspector;
        const res = yield* inspector.execCommand({
          threadId,
          executionClass: "C",
          cmd: ["git", "rev-parse", "HEAD"],
        });
        expect(res.exitCode).toBe(0);
        expect(res.stdout).toBe("ok\n");
        // Yield so the forked idle fiber enters Effect.sleep before advancing TestClock, then assert
        // cleanup INSIDE Effect.provide(layer) so we verify idle teardown, not layer finalization.
        yield* Effect.yieldNow;
        yield* TestClock.adjust("61 seconds");
        yield* Deferred.await(removedDone);
        expect(detached.length).toBe(1);
        expect(stopped).toEqual(["cid-pool-c-1"]);
        expect(removed).toEqual(["cid-pool-c-1"]);
      }).pipe(Effect.provide(layer));
    }).pipe(Effect.scoped),
  );

  it.effect(
    "ContainerCheckpoints uses -z numstat, fails on truncated numstat, and restores with excludePaths + unstaged index",
    () =>
      Effect.gen(function* () {
        const commands: Array<ReadonlyArray<string>> = [];
        let truncateNumstat = false;
        const mockInspector = {
          execCommand: (input: ContainerInspector.ContainerExecCommandInput) =>
            Effect.sync(() => {
              commands.push(input.cmd);
              if (input.cmd.includes("--numstat")) {
                return {
                  exitCode: 0,
                  stdout: "2\t1\tsrc/a.ts\0-\t-\tbin/file.png\0",
                  stderr: "",
                  stdoutTruncated: truncateNumstat,
                  stderrTruncated: false,
                };
              }
              if (input.cmd.includes("--patch")) {
                return {
                  exitCode: 0,
                  stdout: "diff --git a/src/a.ts b/src/a.ts\n",
                  stderr: "",
                  stdoutTruncated: false,
                  stderrTruncated: false,
                };
              }
              if (input.cmd[0] === "/bin/sh") {
                return {
                  exitCode: 0,
                  stdout: "1\n",
                  stderr: "",
                  stdoutTruncated: false,
                  stderrTruncated: false,
                };
              }
              return {
                exitCode: 0,
                stdout: "a".repeat(40),
                stderr: "",
                stdoutTruncated: false,
                stderrTruncated: false,
              };
            }),
          invalidateThread: () => Effect.void,
        } satisfies ContainerInspector.ContainerInspector["Service"];

        const ops = ContainerCheckpoints.makeContainerCheckpointOps({
          threadId: ThreadId.make("t-ckpt"),
          cwd: "/tmp/wt/t-ckpt",
          inspector: mockInspector,
        });

        const diff = yield* ops.diffCheckpoints({
          cwd: "/tmp/wt/t-ckpt",
          fromCheckpointRef: CheckpointRef.make("refs/noli/checkpoints/0"),
          toCheckpointRef: CheckpointRef.make("refs/noli/checkpoints/1"),
          fallbackFromToHead: false,
          ignoreWhitespace: false,
          format: "numstat",
        });
        expect(diff).toBe("2\t1\tsrc/a.ts\0-\t-\tbin/file.png\0");
        expect(commands.some((c) => c.includes("--numstat") && c.includes("-z"))).toBe(true);

        truncateNumstat = true;
        const truncatedExit = yield* Effect.exit(
          ops.diffCheckpoints({
            cwd: "/tmp/wt/t-ckpt",
            fromCheckpointRef: CheckpointRef.make("refs/noli/checkpoints/0"),
            toCheckpointRef: CheckpointRef.make("refs/noli/checkpoints/1"),
            fallbackFromToHead: false,
            ignoreWhitespace: false,
            format: "numstat",
          }),
        );
        expect(Exit.isFailure(truncatedExit)).toBe(true);

        commands.length = 0;
        const restored = yield* ops.restoreCheckpoint({
          cwd: "/tmp/wt/t-ckpt",
          checkpointRef: CheckpointRef.make("refs/noli/checkpoints/1"),
          excludePaths: [".noli-keep", "logs/"],
          fallbackToHead: false,
        });
        expect(restored).toBe(true);
        const restoreShell = commands.find((c) => c[0] === "/bin/sh")?.[2] ?? "";
        expect(restoreShell).toContain("ls-files --cached --with-tree=");
        expect(restoreShell).toContain("--worktree --staged");
        expect(restoreShell).toContain(":(exclude,top).noli-keep");
        expect(restoreShell).toContain(":(exclude,top)logs");
        expect(restoreShell).toContain("reset --quiet");
        expect(restoreShell).toContain("CLEAN_RC=0");
      }),
  );

  it.effect(
    "ContainerGitAuthz authorizes GET info/refs push discovery, rejects empty POST push, fails closed on hook error, and fails closed fast-forward when defaultBranch is null",
    () =>
      Effect.gen(function* () {
        const threadId = ThreadId.make("t-git-authz");
        const now = DateTime.formatIso(yield* DateTime.now);
        const pushedRefRecords: Array<string> = [];
        const mockGitLayer = Layer.succeed(ContainerGit.ContainerGit, {
          readHostRemotes: () =>
            Effect.succeed([
              {
                name: "origin",
                host: "github.com",
                repoPath: "/acme/app.git",
                normalizedRepo: "github.com/acme/app",
                sanitizedHttpsUrl: "https://github.com/acme/app.git",
              },
            ]),
        } as unknown as ContainerGit.ContainerGit["Service"]);
        const mockCredsLayer = Layer.succeed(ContainerGitCredentials.ContainerGitCredentials, {
          resolveHeaders: () => Effect.succeed({ Authorization: "Basic Z2l0OnRva2Vu" }),
          invalidate: () => Effect.void,
        });
        const mockStoreLayer = Layer.succeed(ContainerStore.ContainerStore, {
          get: () =>
            Effect.succeed({
              threadId,
              projectId: ProjectId.make("p-1"),
              executionTarget: "container",
              workspaceMode: "bind_worktree",
              worktreePath: "/tmp/wt/t-git-authz",
              projectRootPath: "/tmp/repo",
              containerId: "cid-1",
              engineId: "eng-1",
              image: "img",
              toolsVolume: null,
              gitdirVolume: null,
              homeVolume: null,
              baseRef: null,
              baseCommit: "a".repeat(40),
              generation: 1,
              revision: 1,
              desiredRevision: 1,
              configDigest: null,
              forceDelete: false,
              deleteBlockedReason: null,
              worktreeRemovedAt: null,
              desiredState: "running",
              actualState: "running",
              taintReason: null,
              lastError: null,
              createdAt: now,
              updatedAt: now,
            }),
          getRuntimeMeta: () =>
            Effect.succeed({
              threadId,
              claudeVolume: null,
              codexVolume: null,
              opencodeVolume: null,
              antigravityVolume: null,
              workspaceVolume: null,
              workspaceSeededAt: null,
              volumeLayout: 3,
              gitdirSeededAt: now,
              threadBranch: "feat/demo",
              overlayDesired: null,
              overlayMounted: null,
              clearHomePending: false,
              blockedOverflow: 0,
              uncommittedFiles: null,
              purgeAfter: null,
              retentionBlockedReason: null,
            }),
          hasConfirmedPushRef: () => Effect.succeed(false),
          recordConfirmedPushRefs: (input: {
            readonly refs: ReadonlyArray<{ readonly ref: string }>;
          }) =>
            Effect.sync(() => {
              pushedRefRecords.push(...input.refs.map((r) => r.ref));
            }),
        } as unknown as ContainerStore.ContainerStore["Service"]);
        const mockRuntimeLayer = Layer.succeed(ContainerRuntime.ContainerRuntime, {} as never);

        const spawnedCommands: Array<ReadonlyArray<string>> = [];
        const mockSpawnerLayer = Layer.succeed(ChildProcessSpawner.ChildProcessSpawner, {
          spawn: (cmd: { readonly _tag?: string; readonly args?: ReadonlyArray<string> }) => {
            const args = cmd.args ?? [];
            spawnedCommands.push(args);
            if (cmd._tag === "StandardCommand" && args.includes("config")) {
              return Effect.succeed({
                pid: 1,
                stdout: Stream.empty,
                stderr: Stream.empty,
                exitCode: Effect.succeed(1),
                kill: () => Effect.void,
              });
            }
            return Effect.die(
              `unexpected host git spawn in mock ContainerGitAuthz test: ${args.join(" ")}`,
            );
          },
        } as unknown as ChildProcessSpawner.ChildProcessSpawner["Service"]);

        const authzLayer = ContainerGitAuthz.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              mockGitLayer,
              mockCredsLayer,
              mockStoreLayer,
              mockRuntimeLayer,
              mockSpawnerLayer,
            ),
          ),
        );

        yield* Effect.gen(function* () {
          const svc = yield* ContainerGitAuthz.ContainerGitAuthz;
          const { binding } = yield* svc.prepareForThread({
            threadId,
            generation: 1,
            projectRootPath: "/tmp/repo",
          });

          // GET /info/refs?service=git-receive-pack (discovery: empty refUpdates, no pushId).
          const discovery = yield* binding.authorizeGit({
            threadId,
            generation: 1,
            host: "github.com",
            repoPath: "/acme/app.git",
            service: "git-receive-pack",
            isPush: true,
            isProbe: false,
            method: "GET",
            path: "/acme/app.git/info/refs?service=git-receive-pack",
            refUpdates: [],
            pushOptions: [],
          });
          expect(discovery.allowed).toBe(true);
          expect(discovery.pushId).toBeUndefined();
          expect(discovery.injectHeaders).toEqual({ Authorization: "Basic Z2l0OnRva2Vu" });

          // Explicit POST /git-receive-pack with empty refUpdates must fail fast (403, "1 and 200")
          // before attempting host git ls-remote.
          const emptyPost = yield* binding.authorizeGit({
            threadId,
            generation: 1,
            host: "github.com",
            repoPath: "/acme/app.git",
            service: "git-receive-pack",
            isPush: true,
            isProbe: false,
            method: "POST",
            path: "/acme/app.git/git-receive-pack",
            refUpdates: [],
            pushOptions: [],
          });
          expect(emptyPost.allowed).toBe(false);
          expect(emptyPost.denyStatus).toBe(403);
          expect(emptyPost.denyReason).toContain("1 and 200");
        }).pipe(Effect.provide(authzLayer));
        expect(spawnedCommands.every((args) => !args.includes("ls-remote"))).toBe(true);

        // Pre-push hook check fails closed on non-ENOENT error (e.g. NUL byte / EINVAL) and allows clean ENOENT.
        const missingHook = yield* Effect.promise(() =>
          ContainerGitAuthz.inspectHostPrePushHookPath("/tmp/definitely-missing-noli-hook-xyz"),
        );
        expect(missingHook.blocked).toBe(false);
        const errorHook = yield* Effect.promise(() =>
          ContainerGitAuthz.inspectHostPrePushHookPath("/tmp/bad\0hook"),
        );
        expect(errorHook.blocked).toBe(true);

        // Fast-forward guard fails closed when defaultBranch is null.
        expect(
          ContainerGit.shouldFastForwardHostBranch({
            threadBranch: "feat/demo",
            defaultBranch: null,
            explicitImport: true,
          }),
        ).toBe(false);
        expect(
          ContainerGit.shouldFastForwardHostBranch({
            threadBranch: "main",
            defaultBranch: "main",
            explicitImport: true,
          }),
        ).toBe(false);
        expect(
          ContainerGit.shouldFastForwardHostBranch({
            threadBranch: "feat/demo",
            defaultBranch: "main",
            explicitImport: false,
          }),
        ).toBe(false);
        expect(
          ContainerGit.shouldFastForwardHostBranch({
            threadBranch: "feat/demo",
            defaultBranch: "main",
            explicitImport: true,
          }),
        ).toBe(true);
      }),
  );
});

describe("Gate E1: Engine Identity Enforcement, Migration 013 & M1 Runtime Resource Backfill", () => {
  it.effect(
    "refuses 404 confirmation on mismatched or unverified engine identity and blocks engine switching during active ops",
    () =>
      Effect.gen(function* () {
        const sendCalls: Array<string> = [];
        const slowOpStarted = yield* Deferred.make<void>();
        const slowOpRelease = yield* Deferred.make<void>();
        const endpoint = { socketPath: "/var/run/docker-b.sock", source: "known" as const };
        const fakeEngineLayer = Layer.succeed(
          DockerEngine.DockerEngine,
          DockerEngine.DockerEngine.of({
            discover: () => Effect.succeed({ candidates: [endpoint], selected: endpoint }),
            connect: () =>
              Effect.succeed({
                endpoint,
                info: {
                  id: DockerEngineId.make("engine-b"),
                  name: "engine-b",
                  product: "linux",
                  version: "27.0.0",
                  os: "linux",
                  architecture: "arm64",
                  rootless: false,
                  windowsContainers: false,
                },
                rootless: false,
                windowsContainers: false,
                containerEngine: {
                  kind: "profile",
                  profile: {
                    family: "docker",
                    engineId: DockerEngineId.make("engine-b"),
                    rootless: false,
                  },
                },
                send: (op: string, _method: string, path: string) =>
                  Effect.gen(function* () {
                    sendCalls.push(`${op}:${path}`);
                    if (op === "verifyContainerAbsent" && path.includes("cid-slow")) {
                      yield* Deferred.succeed(slowOpStarted, undefined);
                      yield* Deferred.await(slowOpRelease);
                    }
                    // Always return 404 to prove a wrong/unverified engine NEVER confirms absence or cleanup.
                    return { status: 404, body: { message: "not found" } };
                  }),
                call: () => Effect.succeed({ status: 404, bytes: Buffer.alloc(0) }),
                read: () => Effect.die("unused"),
                events: () => Stream.empty,
              } as unknown as DockerEngine.DockerConnection),
          }),
        );

        const pathsLayer = Layer.succeed(
          ContainerPaths.ContainerPaths,
          ContainerPaths.ContainerPaths.of({
            stateDir: "/tmp/noli-e1-test",
            controlSocketPath: "/tmp/noli-e1-test/b.sock",
            ingressSocketPath: "/tmp/noli-e1-test/i.sock",
            caRootDir: "/tmp/noli-e1-test/ca",
            gitPointersDir: "/tmp/noli-e1-test/gp",
            identitiesDir: "/tmp/noli-e1-test/id",
            caDirFor: (id) => `/tmp/noli-e1-test/ca/${id}`,
            gitPointerPathFor: (id) => `/tmp/noli-e1-test/gp/${id}.gitfile`,
            passwdPathFor: (id) => `/tmp/noli-e1-test/id/${id}.passwd`,
            groupPathFor: (id) => `/tmp/noli-e1-test/id/${id}.group`,
          }),
        );
        const toolsLayer = Layer.succeed(
          ContainerToolsVolume.ContainerToolsVolume,
          ContainerToolsVolume.ContainerToolsVolume.of({
            ensureToolsVolume: () =>
              Effect.succeed({ volumeName: "noli-tools-test", arch: "arm64" as const }),
          }),
        );
        let storeListFails = false;
        let activeStoreRecords: Array<ContainerRecord> = [];
        const fakeStoreLayer = Layer.succeed(ContainerStore.ContainerStore, {
          listAllActiveContainers: () =>
            storeListFails
              ? Effect.fail(
                  new ContainerOperationError({
                    operation: "listAllActiveContainers",
                    detail: "sqlite busy",
                  }),
                )
              : Effect.succeed(activeStoreRecords),
          registerRuntimeResource: () => Effect.void,
          setRuntimeResourceDockerId: () => Effect.void,
          removeRuntimeResource: () => Effect.void,
          removeRuntimeResourceByDockerId: () => Effect.void,
        } as unknown as ContainerStore.ContainerStore["Service"]);
        const settingsLayer = ServerSettings.layerTest({ dockerEngine: "/var/run/docker-b.sock" });
        const runtimeLayer = ContainerRuntime.layer.pipe(
          Layer.provide(
            Layer.mergeAll(
              fakeEngineLayer,
              fakeStoreLayer,
              pathsLayer,
              toolsLayer,
              settingsLayer,
              Layer.succeed(HostProcess.Platform, "linux"),
              Layer.succeed(HostProcess.HomeDirectory, "/tmp"),
              Layer.succeed(HostProcess.Environment, {}),
            ),
          ),
        );

        const runtime = yield* ContainerRuntime.ContainerRuntime.pipe(Effect.provide(runtimeLayer));
        const threadId = ThreadId.make("t-e1-mismatch");

        // 1. Mismatched engineId ("engine-a" vs connected "engine-b") refuses EVERY lifecycle op before HTTP send.
        const mismatchedOps = [
          runtime.verifyContainerAbsent("cid-1", "engine-a"),
          runtime.stopContainer("cid-1", "engine-a"),
          runtime.removeContainer("cid-1", "engine-a"),
          runtime.removeVolumes(["noli-home-x"], "engine-a"),
          runtime.startExistingContainer("cid-1", "engine-a"),
          runtime.removeGitInspectOrphan(threadId, "engine-a"),
          runtime.removeWorkspaceInspectOrphan(threadId, "engine-a"),
          // Unverified (null / empty) engine identity MUST also fail closed.
          runtime.verifyContainerAbsent("cid-1", null),
          runtime.removeContainer("cid-1", ""),
          runtime.removeVolumes(["noli-home-x"], null),
          // Family mismatch ("podman" vs connected "docker") MUST fail closed.
          runtime.verifyContainerAbsent("cid-1", {
            family: "podman",
            engineId: DockerEngineId.make("engine-b"),
          }),
        ] as const;

        for (const op of mismatchedOps) {
          const exit = yield* Effect.exit(op);
          expect(Exit.isFailure(exit)).toBe(true);
          if (Exit.isFailure(exit)) {
            expect(Cause.squash(exit.cause)).toBeInstanceOf(ContainerEngineUnavailable);
          }
        }
        expect(sendCalls).toEqual([]);

        // 2. Engine switch is blocked while an active engine operation is in flight and allowed once idle.
        const inflightFiber = yield* Effect.forkChild(
          runtime.verifyContainerAbsent("cid-slow", "engine-b"),
        );
        yield* Deferred.await(slowOpStarted);
        expect(yield* runtime.hasActiveEngineOperations!()).toBe(true);

        const blockedSwitch = yield* Effect.exit(
          runtime.assertEngineSwitchAllowed!("/var/run/docker-other.sock"),
        );
        expect(Exit.isFailure(blockedSwitch)).toBe(true);
        if (Exit.isFailure(blockedSwitch)) {
          const err = Cause.squash(blockedSwitch.cause);
          expect(err).toBeInstanceOf(ContainerConfinementError);
          expect((err as ContainerConfinementError).code).toBe("engine_switch_blocked");
        }

        yield* Deferred.succeed(slowOpRelease, undefined);
        expect(yield* Fiber.join(inflightFiber)).toBe(true);
        expect(yield* runtime.hasActiveEngineOperations!()).toBe(false);
        yield* runtime.assertEngineSwitchAllowed!("/var/run/docker-other.sock");

        // 3. Engine switch is also blocked when any live, stopping, or pending-cleanup container exists,
        // or when ContainerStore cannot be read (fail closed).
        const baseLiveRecord: ContainerRecord = {
          threadId,
          projectId: ProjectId.make("p-e1"),
          executionTarget: "container",
          workspaceMode: "bind_worktree",
          worktreePath: "/tmp/wt-e1",
          projectRootPath: "/tmp/repo-e1",
          containerId: "cid-e1",
          engineId: "engine-b",
          image: "buildpack-deps:noble-scm",
          toolsVolume: null,
          gitdirVolume: null,
          homeVolume: null,
          baseRef: null,
          baseCommit: null,
          generation: 1,
          revision: 1,
          desiredRevision: 1,
          configDigest: null,
          forceDelete: false,
          deleteBlockedReason: null,
          worktreeRemovedAt: null,
          desiredState: "running",
          actualState: "running",
          taintReason: null,
          lastError: null,
          createdAt: "2027-01-01T00:00:00.000Z",
          updatedAt: "2027-01-01T00:00:00.000Z",
        };
        for (const variant of [
          { desiredState: "running" as const, actualState: "running" as const },
          { desiredState: "stopped" as const, actualState: "stopping" as const },
          { desiredState: "deleted" as const, actualState: "stopped" as const },
        ]) {
          activeStoreRecords = [{ ...baseLiveRecord, ...variant }];
          const exit = yield* Effect.exit(
            runtime.assertEngineSwitchAllowed!("/var/run/docker-other.sock"),
          );
          expect(Exit.isFailure(exit)).toBe(true);
          if (Exit.isFailure(exit)) {
            expect((Cause.squash(exit.cause) as ContainerConfinementError).code).toBe(
              "engine_switch_blocked",
            );
          }
        }
        storeListFails = true;
        const readFailExit = yield* Effect.exit(
          runtime.assertEngineSwitchAllowed!("/var/run/docker-other.sock"),
        );
        expect(Exit.isFailure(readFailExit)).toBe(true);
        storeListFails = false;

        // Stopped container with desiredState === "stopped" permits switching cleanly.
        activeStoreRecords = [
          { ...baseLiveRecord, desiredState: "stopped", actualState: "stopped" },
        ];
        yield* runtime.assertEngineSwitchAllowed!("/var/run/docker-other.sock");
      }),
  );

  it.effect(
    "persists migration 013 columns, backfills legacy M1 runtime resources idempotently, and refuses reviving revoked grants",
    () =>
      Effect.gen(function* () {
        const store = yield* ContainerStore.ContainerStore;
        const sql = yield* SqlClient.SqlClient;
        const threadId = ThreadId.make("t-m3-store");
        const projectId = ProjectId.make("p-m3-store");
        const now = "2027-01-01T00:00:00.000Z";

        // Seed a legacy M1 thread_containers row directly in SQLite (simulating pre-M2/M3 upgrade).
        yield* sql`
          INSERT INTO thread_containers (
            thread_id, project_id, execution_target, workspace_mode,
            worktree_path, project_root_path, container_id, engine_id, image,
            tools_volume, gitdir_volume, home_volume, claude_volume, codex_volume,
            opencode_volume, antigravity_volume, workspace_volume,
            generation, revision, desired_revision, desired_state, actual_state,
            created_at, updated_at
          ) VALUES (
            ${threadId}, ${projectId}, 'container', 'volume',
            NULL, '/tmp/sentinel-repo', 'cid-m1-legacy', 'engine-legacy', 'buildpack-deps:noble-scm',
            'noli-tools-legacy', 'noli-gitdir-legacy', 'noli-home-legacy', 'noli-claude-legacy', 'noli-codex-legacy',
            'noli-opencode-legacy', 'noli-ag-legacy', 'noli-ws-legacy',
            1, 1, 1, 'running', 'running',
            ${now}, ${now}
          )
        `;

        // First backfill pass registers all legacy container & volume resources into container_runtime_resources.
        const firstCount = yield* store.backfillRuntimeResourcesFromThreads!();
        expect(firstCount).toBeGreaterThanOrEqual(8);
        expect(store.isRuntimeResource("engine-legacy", "container", "cid-m1-legacy")).toBe(true);
        expect(store.isRuntimeResource("engine-legacy", "volume", "noli-opencode-legacy")).toBe(
          true,
        );
        expect(store.isRuntimeResource("engine-legacy", "volume", "noli-ws-legacy")).toBe(true);

        // Second backfill pass MUST be a strict no-op (0 writes at steady state).
        expect(yield* store.backfillRuntimeResourcesFromThreads!()).toBe(0);

        // Migration 013 columns round-trip through updateState & getRuntimeMeta.
        yield* store.updateState(threadId, {
          workspaceSeededAt: now,
          uncommittedFiles: 4,
          purgeAfter: "2027-01-08T00:00:00.000Z",
          retentionBlockedReason: "unimported_commits",
          updatedAt: now,
        });
        const meta = yield* store.getRuntimeMeta(threadId);
        expect(meta).toMatchObject({
          opencodeVolume: "noli-opencode-legacy",
          antigravityVolume: "noli-ag-legacy",
          workspaceVolume: "noli-ws-legacy",
          workspaceSeededAt: now,
          uncommittedFiles: 4,
          purgeAfter: "2027-01-08T00:00:00.000Z",
          retentionBlockedReason: "unimported_commits",
        });

        // Revoked grant IDs cannot be resurrected via insertGrant.
        expect(
          yield* store.insertGrant({
            id: "grant-no-resurrect",
            scope: "thread",
            threadId,
            projectId,
            kind: "site",
            target: "docs.rs",
            mode: null,
            createdAt: now,
            revokedAt: null,
          }),
        ).toEqual({ status: "inserted", id: "grant-no-resurrect" });
        yield* store.revokeGrant("grant-no-resurrect", "2027-01-01T00:01:00.000Z");
        expect(
          yield* store.insertGrant({
            id: "grant-no-resurrect",
            scope: "thread",
            threadId,
            projectId,
            kind: "site",
            target: "docs.rs",
            mode: null,
            createdAt: now,
            revokedAt: null,
          }),
        ).toEqual({ status: "revoked", id: "grant-no-resurrect" });
        expect(yield* store.listActiveThreadGrants(threadId)).toEqual([]);

        // Conflicting payload for an active grant ID returns conflict and leaves existing untouched.
        expect(
          yield* store.insertGrant({
            id: "grant-immutable",
            scope: "thread",
            threadId,
            projectId,
            kind: "site",
            target: "crates.io",
            mode: null,
            createdAt: now,
            revokedAt: null,
          }),
        ).toEqual({ status: "inserted", id: "grant-immutable" });
        expect(
          yield* store.insertGrant({
            id: "grant-immutable",
            scope: "thread",
            threadId,
            projectId,
            kind: "site",
            target: "evil.example",
            mode: null,
            createdAt: now,
            revokedAt: null,
          }),
        ).toEqual({ status: "conflict", id: "grant-immutable" });
        expect((yield* store.listActiveThreadGrants(threadId)).map((g) => g.target)).toEqual([
          "crates.io",
        ]);

        // Duplicate folder insert never downgrades an active "rw" grant to "ro".
        expect(
          yield* store.insertGrant({
            id: "grant-folder-rw",
            scope: "thread",
            threadId,
            projectId,
            kind: "folder",
            target: "/srv/shared",
            mode: "rw",
            createdAt: now,
            revokedAt: null,
          }),
        ).toEqual({ status: "inserted", id: "grant-folder-rw" });
        expect(
          yield* store.insertGrant({
            id: "grant-folder-ro-dup",
            scope: "thread",
            threadId,
            projectId,
            kind: "folder",
            target: "/srv/shared",
            mode: "ro",
            createdAt: now,
            revokedAt: null,
          }),
        ).toEqual({ status: "duplicate", id: "grant-folder-rw" });
        expect(
          (yield* store.listActiveThreadGrants(threadId)).find((g) => g.id === "grant-folder-rw")
            ?.mode,
        ).toBe("rw");
      }).pipe(
        Effect.provide(
          ContainerStore.layer.pipe(
            Layer.provideMerge(SqlitePersistence.layerMemory),
            Layer.provide(NodeServices.layer),
          ),
        ),
      ),
  );

  it("validates restricted_env Git allowlist matching container-broker PR #3", () => {
    const env = ContainerBroker.buildRestrictedGitEnv({
      GIT_CONFIG_COUNT: "2",
      GIT_CONFIG_KEY_0: "user.name",
      GIT_CONFIG_VALUE_0: "Noli Agent",
      GIT_CONFIG_KEY_1: "user.email",
      GIT_CONFIG_VALUE_1: "agent@example.com",
      GIT_TERMINAL_PROMPT: "0",
      GIT_CONFIG_PARAMETERS: "'core.sshCommand=evil'",
      GIT_CONFIG_GLOBAL: "/tmp/evil.gitconfig",
      GIT_CONFIG_SYSTEM: "/tmp/evil-sys.gitconfig",
      GIT_CONFIG_NOSYSTEM: "1",
      GIT_CONFIG_KEY_2: "orphaned.key",
      GIT_CONFIG_VALUE_2: "orphaned.val",
      LD_PRELOAD: "/evil.so",
      ANTHROPIC_API_KEY: "secret",
    });
    expect(env).toContain("GIT_CONFIG_COUNT=2");
    expect(env).toContain("GIT_CONFIG_KEY_0=user.name");
    expect(env).toContain("GIT_CONFIG_VALUE_0=Noli Agent");
    expect(env).toContain("GIT_TERMINAL_PROMPT=0");
    for (const forbidden of [
      "GIT_CONFIG_PARAMETERS=",
      "GIT_CONFIG_GLOBAL=",
      "GIT_CONFIG_SYSTEM=",
      "GIT_CONFIG_NOSYSTEM=",
      "GIT_CONFIG_KEY_2=",
      "LD_PRELOAD=",
      "ANTHROPIC_API_KEY=",
    ]) {
      expect(env.some((entry) => entry.startsWith(forbidden))).toBe(false);
    }

    // Non-"0" GIT_TERMINAL_PROMPT, mismatched GIT_CONFIG_COUNT, over-cap count, empty key, and oversized values are dropped.
    expect(
      ContainerBroker.buildRestrictedGitEnv({
        GIT_CONFIG_COUNT: "2",
        GIT_CONFIG_KEY_0: "user.name",
        GIT_CONFIG_VALUE_0: "Noli Agent",
        GIT_TERMINAL_PROMPT: "0",
      }),
    ).toEqual(["GIT_TERMINAL_PROMPT=0"]);
    expect(
      ContainerBroker.buildRestrictedGitEnv({
        GIT_TERMINAL_PROMPT: "1",
        GIT_CONFIG_COUNT: "257",
      }),
    ).toEqual([]);
    expect(
      ContainerBroker.buildRestrictedGitEnv({
        GIT_CONFIG_COUNT: "1",
        GIT_CONFIG_KEY_0: "",
        GIT_CONFIG_VALUE_0: "x",
      }),
    ).toEqual([]);
    expect(
      ContainerBroker.buildRestrictedGitEnv({
        GIT_CONFIG_COUNT: "1",
        GIT_CONFIG_KEY_0: "user.name",
        GIT_CONFIG_VALUE_0: "a".repeat(4097),
      }),
    ).toEqual([]);
  });

  it.live(
    "drives ContainerBroker PR #3 C2C bind/list/watch bulk_epoch and restricted socket probe over Unix sockets",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const dir = yield* Effect.acquireRelease(
            Effect.sync(() => NodeFS.mkdtempSync("/tmp/noli-cb-m4a-")),
            (p) => Effect.sync(() => NodeFS.rmSync(p, { recursive: true, force: true })),
          );
          const controlSock = NodePath.join(dir, "b.sock");
          const restrictedSock = MeshPaths.restrictedBrokerSocketPath(controlSock);
          const receivedOps: Array<string> = [];
          const restrictedReqs: Array<Record<string, unknown>> = [];

          yield* Effect.acquireRelease(
            Effect.callback<NodeNet.Server>((resume) => {
              const server = NodeNet.createServer((conn) => {
                let buf = "";
                conn.on("data", (chunk) => {
                  buf += chunk.toString("utf8");
                  const nl = buf.indexOf("\n");
                  if (nl < 0) return;
                  const req = JSON.parse(buf.slice(0, nl)) as Record<string, unknown>;
                  receivedOps.push(String(req.op));
                  if (req.op === "c2c_bind") {
                    conn.end(
                      `${JSON.stringify({ ok: true, listen_port: 45_321, bulk_epoch: 3 })}\n`,
                    );
                  } else if (req.op === "c2c_list") {
                    conn.end(
                      `${JSON.stringify({
                        ok: true,
                        bulk_epoch: 3,
                        c2c_bindings: [{ grant_id: "g-1", listen_port: 45_321 }],
                      })}\n`,
                    );
                  } else if (req.op === "c2c_watch") {
                    conn.write(
                      `${JSON.stringify({
                        ok: true,
                        type: "snapshot",
                        bulk_epoch: 3,
                        bindings: [{ grant_id: "g-1", listen_port: 45_321 }],
                      })}\n` +
                        `${JSON.stringify({
                          ok: true,
                          type: "update",
                          bulk_epoch: 4,
                          bindings: [{ grant_id: "g-1", listen_port: 45_322 }],
                        })}\n`,
                    );
                    conn.end();
                  } else {
                    conn.end(`${JSON.stringify({ ok: true })}\n`);
                  }
                });
              });
              server.listen(controlSock, () => resume(Effect.succeed(server)));
            }),
            (server) => Effect.sync(() => server.close()),
          );

          yield* Effect.acquireRelease(
            Effect.callback<NodeNet.Server>((resume) => {
              const server = NodeNet.createServer((conn) => {
                let buf = "";
                conn.on("data", (chunk) => {
                  buf += chunk.toString("utf8");
                  const nl = buf.indexOf("\n");
                  if (nl < 0) return;
                  const req = JSON.parse(buf.slice(0, nl)) as Record<string, unknown>;
                  restrictedReqs.push(req);
                  if (req.version === 1 && req.op === "capabilities") {
                    conn.end(
                      `${JSON.stringify({
                        ok: true,
                        mesh_broker_api: 1,
                        ops: ["dial_local", "exec_stdio", "sftp_stdio"],
                      })}\n`,
                    );
                  } else {
                    conn.end(`${JSON.stringify({ ok: false, error_code: "invalid_request" })}\n`);
                  }
                });
              });
              server.listen(restrictedSock, () => resume(Effect.succeed(server)));
            }),
            (server) => Effect.sync(() => server.close()),
          );

          const pathsLayer = Layer.succeed(
            ContainerPaths.ContainerPaths,
            ContainerPaths.ContainerPaths.of({
              stateDir: dir,
              controlSocketPath: controlSock,
              ingressSocketPath: NodePath.join(dir, "i.sock"),
              caRootDir: NodePath.join(dir, "ca"),
              gitPointersDir: NodePath.join(dir, "gp"),
              identitiesDir: NodePath.join(dir, "id"),
              caDirFor: (id) => NodePath.join(dir, "ca", id),
              gitPointerPathFor: (id) => NodePath.join(dir, "gp", `${id}.gitfile`),
              passwdPathFor: (id) => NodePath.join(dir, "id", `${id}.passwd`),
              groupPathFor: (id) => NodePath.join(dir, "id", `${id}.group`),
            }),
          );
          const brokerLayer = ContainerBroker.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                ServerConfig.layerTest(process.cwd(), { prefix: "noli-cb-cfg-" }),
                pathsLayer,
              ).pipe(Layer.provide(NodeServices.layer)),
            ),
          );

          const builtBroker = yield* Layer.build(brokerLayer);
          const broker = Context.get(builtBroker, ContainerBroker.ContainerBroker);
          expect(broker.restrictedSocketPath).toBe(restrictedSock);

          const probed = yield* broker.probeRestrictedSocket!();
          expect(restrictedReqs).toEqual([{ version: 1, op: "capabilities" }]);
          expect(probed).toMatchObject({
            ok: true,
            meshBrokerApi: 1,
            ops: ["dial_local", "exec_stdio", "sftp_stdio"],
          });

          // Rejects reserved ports, malformed mesh grant IDs, and overlong mesh endpoints before hitting socket.
          expect(
            Exit.isFailure(
              yield* Effect.exit(
                broker.c2cBind!({
                  grantId: "g-reserved",
                  mode: "local",
                  sourceThreadId: ThreadId.make("t-src"),
                  sourceGeneration: 1,
                  targetThreadId: ThreadId.make("t-dst"),
                  targetGeneration: 1,
                  targetPort: 18080,
                }),
              ),
            ),
          ).toBe(true);
          expect(
            Exit.isFailure(
              yield* Effect.exit(
                broker.c2cBind!({
                  grantId: "not-64-hex",
                  mode: "mesh",
                  sourceThreadId: ThreadId.make("t-src"),
                  sourceGeneration: 1,
                  meshC2cEndpoint: "/tmp/mesh.sock.c2c",
                }),
              ),
            ),
          ).toBe(true);
          expect(
            Exit.isFailure(
              yield* Effect.exit(
                broker.c2cBind!({
                  grantId: "a".repeat(64),
                  mode: "mesh",
                  sourceThreadId: ThreadId.make("t-src"),
                  sourceGeneration: 1,
                  meshC2cEndpoint: `/${"x".repeat(105)}`,
                }),
              ),
            ),
          ).toBe(true);

          const bound = yield* broker.c2cBind!({
            grantId: "g-1",
            mode: "local",
            sourceThreadId: ThreadId.make("t-src"),
            sourceGeneration: 1,
            targetThreadId: ThreadId.make("t-dst"),
            targetGeneration: 1,
            targetPort: 8080,
          });
          expect(bound).toEqual({ listenPort: 45_321, bulkEpoch: 3 });

          const listed = yield* broker.c2cList!({
            threadId: ThreadId.make("t-src"),
            generation: 1,
          });
          expect(listed.bulk_epoch).toBe(3);
          expect(listed.bindings).toEqual([{ grant_id: "g-1", listen_port: 45_321 }]);

          const frames = yield* broker.c2cWatch!({
            threadId: ThreadId.make("t-src"),
            generation: 1,
          }).pipe(Stream.take(2), Stream.runCollect);
          expect([...frames].map((f) => f.bulk_epoch)).toEqual([3, 4]);
          expect([...frames].map((f) => f.bindings)).toEqual([
            [{ grant_id: "g-1", listen_port: 45_321 }],
            [{ grant_id: "g-1", listen_port: 45_322 }],
          ]);

          yield* broker.c2cUnbind!({ grantId: "g-1" });
          yield* broker.modelRevoke!({ threadId: ThreadId.make("t-src"), generation: 1 });
          expect(receivedOps).toEqual([
            "c2c_bind",
            "c2c_list",
            "c2c_watch",
            "c2c_unbind",
            "model_revoke",
          ]);
        }),
      ),
  );

  it.effect(
    "ContainerModelGateway invokes ContainerBroker.modelRevoke when a thread binding is unbound",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const revokes: Array<{
            readonly threadId: ThreadId;
            readonly generation?: number | undefined;
            readonly serverId?: string | undefined;
          }> = [];
          const accountId = AccountId.make("acc-openai-1");
          const projectId = ProjectId.make("proj-mgw");
          const threadId = ThreadId.make("thread-mgw");
          const baseUrl = "http://127.0.0.1:11434/v1";
          const fingerprint = computeModelEndpointFingerprint(baseUrl);
          const dir = yield* Effect.acquireRelease(
            Effect.sync(() => NodeFS.mkdtempSync("/tmp/noli-mgw-m4a-")),
            (p) => Effect.sync(() => NodeFS.rmSync(p, { recursive: true, force: true })),
          );
          const pathsLayer = Layer.succeed(
            ContainerPaths.ContainerPaths,
            ContainerPaths.ContainerPaths.of({
              stateDir: dir,
              controlSocketPath: NodePath.join(dir, "b.sock"),
              ingressSocketPath: NodePath.join(dir, "i.sock"),
              caRootDir: NodePath.join(dir, "ca"),
              gitPointersDir: NodePath.join(dir, "gp"),
              identitiesDir: NodePath.join(dir, "id"),
              caDirFor: (id) => NodePath.join(dir, "ca", id),
              gitPointerPathFor: (id) => NodePath.join(dir, "gp", `${id}.gitfile`),
              passwdPathFor: (id) => NodePath.join(dir, "id", `${id}.passwd`),
              groupPathFor: (id) => NodePath.join(dir, "id", `${id}.group`),
            }),
          );
          const account: AccountRecord = {
            id: accountId,
            label: "Local Ollama",
            kind: "opencode-api-key",
            scope: "this_machine",
            state: "ready",
            identity: {},
            enabled: true,
            order: 0,
            weight: 1,
            credentialGeneration: 1,
            endpoint: {
              api: "openaiCompatible",
              baseUrl,
              models: ["qwen2.5-coder:32b"],
            },
          };
          const notUsedBroker = (op: string) =>
            Effect.fail(new ContainerOperationError({ operation: op, detail: "not used" }));

          const brokerLayer = Layer.succeed(
            ContainerBroker.ContainerBroker,
            ContainerBroker.ContainerBroker.of({
              ensureRunning: () => notUsedBroker("ensureRunning"),
              ping: () => notUsedBroker("ping"),
              status: () => notUsedBroker("status"),
              prepareCA: () => notUsedBroker("prepareCA"),
              attach: () => notUsedBroker("attach"),
              detach: () => Effect.void,
              updatePolicy: () => Effect.void,
              execStdioSpec: () => notUsedBroker("execStdioSpec"),
              openExecStream: () => notUsedBroker("openExecStream"),
              openPty: () => notUsedBroker("openPty"),
              fsStat: () => notUsedBroker("fsStat"),
              fsExists: () => Effect.succeed(false),
              fsReaddir: () => notUsedBroker("fsReaddir"),
              fsRead: () => notUsedBroker("fsRead"),
              fsTailOneShot: () => notUsedBroker("fsTailOneShot"),
              fsTailStream: () => Stream.empty,
              dialLocal: () => notUsedBroker("dialLocal"),
              previewBind: () => notUsedBroker("previewBind"),
              previewUnbind: () => Effect.void,
              previewList: () => Effect.succeed([]),
              blockedSnapshot: () => notUsedBroker("blockedSnapshot"),
              watchBlocked: () => Stream.empty,
              modelRevoke: (input) =>
                Effect.sync(() => {
                  revokes.push(input);
                }),
            }),
          );

          const accountStoreLayer = Layer.succeed(AccountStore.AccountStore, {
            list: Effect.succeed([account]),
            apiKey: () =>
              Effect.succeed({
                kind: "opencode-api-key" as const,
                apiKey: Redacted.make("sk-test"),
                endpoint: {
                  api: "openaiCompatible" as const,
                  baseUrl,
                  models: ["qwen2.5-coder:32b"],
                },
              }),
            changes: Stream.empty,
          } as unknown as AccountStore.AccountStore["Service"]);

          const ingressLayer = ContainerIngress.layer.pipe(Layer.provide(pathsLayer));

          const settingsLayer = ServerSettings.layerTest({
            containerPolicy: {
              ...DEFAULT_CONTAINER_POLICY,
              projects: {
                [projectId]: {
                  allowedSites: [],
                  sharedFolders: [],
                  modelAccounts: [
                    {
                      accountId,
                      approvedAt: "2027-01-01T00:00:00.000Z",
                      endpointFingerprint: fingerprint!,
                    },
                  ],
                },
              },
            },
          });

          const gateway = yield* ContainerModelGateway.ContainerModelGateway.pipe(
            Effect.provide(
              ContainerModelGateway.layer.pipe(
                Layer.provide(
                  Layer.mergeAll(accountStoreLayer, settingsLayer, ingressLayer, brokerLayer),
                ),
              ),
            ),
          );

          yield* gateway.bindThreadAccount({
            threadId,
            generation: 5,
            projectId,
            accountId,
          });
          yield* gateway.unbindThread(threadId);
          expect(revokes).toEqual([{ threadId, generation: 5, serverId: accountId }]);
        }),
      ),
  );
});

describe("M4-C1: Rootless Podman qualification caching, SELinux metadata isolation & workspace mode enforcement", () => {
  it.effect(
    "caches Podman qualification per (socket, engineId), invalidates on disconnect, enforces volume-only on enforcing SELinux, and isolates thread vs helper metadata dirs",
    () =>
      Effect.scoped(
        Effect.gen(function* () {
          const tmpRoot = yield* Effect.acquireRelease(
            Effect.promise(() => NodeFSP.mkdtemp(NodePath.join("/tmp", "noli-podman-m4c1-"))),
            (dir) =>
              Effect.promise(() =>
                NodeFSP.rm(dir, { recursive: true, force: true }).catch(() => {}),
              ),
          );
          const volumePath = NodePath.join(tmpRoot, "podman-volumes");
          const graphRoot = NodePath.join(tmpRoot, "podman-storage");
          yield* Effect.promise(async () => {
            await NodeFSP.mkdir(volumePath, { recursive: true });
            await NodeFSP.mkdir(graphRoot, { recursive: true });
          });

          const rawUid = typeof process.getuid === "function" ? process.getuid() : 0;
          const rawGid = typeof process.getgid === "function" ? process.getgid() : 0;
          const testUid = rawUid > 0 && rawGid > 0 ? rawUid : 1000;
          const testGid = rawUid > 0 && rawGid > 0 ? rawGid : 1000;
          const podmanEngineId = DockerEngineId.make(`podman:${"a".repeat(32)}`);
          const endpoint = {
            socketPath: NodePath.join(tmpRoot, "podman.sock"),
            source: "known" as const,
          };
          let connectFails = false;
          let probeVolumeCreates = 0;
          let probeAppearsLocally = true;
          let probeCreateMode: "ok" | "transport_error" | "http_500" = "ok";
          let probeGate: Deferred.Deferred<void> | null = null;
          let probeStarted: Deferred.Deferred<void> | null = null;
          let containerCounter = 0;
          const createdPayloads = new Map<string, Record<string, unknown>>();

          const podmanDetection = {
            kind: "profile" as const,
            profile: {
              family: "podman" as const,
              engineId: podmanEngineId,
              rootless: true as const,
              keepId: true as const,
              selinux: "enforcing" as const,
            },
            libpod: {
              hostname: "fedora-box",
              rootless: true,
              selinuxEnabled: true,
              cgroupVersion: "v2",
              cgroupControllers: ["cpu", "memory", "pids"],
              uidMap: [
                { containerId: 0, hostId: testUid, size: 1 },
                { containerId: 1, hostId: 100_000, size: 65_536 },
              ],
              gidMap: [
                { containerId: 0, hostId: testGid, size: 1 },
                { containerId: 1, hostId: 100_000, size: 65_536 },
              ],
              graphRoot,
              graphDriver: "overlay",
              volumePath,
              transientStore: false,
            },
          };

          const fakeEngineLayer = Layer.succeed(
            DockerEngine.DockerEngine,
            DockerEngine.DockerEngine.of({
              discover: () => Effect.succeed({ candidates: [endpoint], selected: endpoint }),
              connect: () =>
                connectFails
                  ? Effect.fail(new DockerEngineUnavailable({ endpoint: endpoint.socketPath }))
                  : Effect.succeed({
                      endpoint,
                      info: {
                        id: podmanEngineId,
                        name: "podman-rootless",
                        product: "linux",
                        operatingSystem: "Fedora",
                        architecture: "arm64",
                        serverVersion: "5.2.0",
                        apiVersion: "1.44",
                        family: "podman",
                        rootless: true,
                        selinux: "enforcing",
                        workspaceModes: ["volume"],
                      },
                      machine: { cpus: 4, memoryBytes: 8 * 1024 * 1024 * 1024 },
                      rootless: true,
                      windowsContainers: false,
                      containerEngine: podmanDetection,
                      get: () => Effect.succeed({}),
                      send: (op: string, method: string, path: string, body?: unknown) =>
                        Effect.gen(function* () {
                          const req =
                            typeof body === "object" && body !== null
                              ? (body as Record<string, unknown>)
                              : {};
                          if (op === "createEngineProbe" && method === "POST") {
                            probeVolumeCreates += 1;
                            if (probeStarted !== null) {
                              yield* Deferred.succeed(probeStarted, undefined);
                            }
                            if (probeGate !== null) {
                              yield* Deferred.await(probeGate);
                            }
                            if (probeCreateMode === "transport_error") {
                              return yield* new DockerEngineUnavailable({
                                endpoint: endpoint.socketPath,
                              });
                            }
                            if (probeCreateMode === "http_500") {
                              return { status: 500, body: { message: "transient daemon error" } };
                            }
                            const name = String(req.Name ?? "");
                            if (probeAppearsLocally) {
                              yield* Effect.promise(() =>
                                NodeFSP.mkdir(NodePath.join(volumePath, name), {
                                  recursive: true,
                                }),
                              );
                            }
                            return { status: 201, body: { Name: name } };
                          }
                          return yield* Effect.promise(async () => {
                            if (op === "removeEngineProbe" && method === "DELETE") {
                              const name = path.split("/").at(-1) ?? "";
                              await NodeFSP.rm(NodePath.join(volumePath, name), {
                                recursive: true,
                                force: true,
                              }).catch(() => {});
                              return { status: 204, body: null };
                            }
                            if (method === "GET" && path.startsWith("/images/")) {
                              return { status: 200, body: { Id: "sha256:test" } };
                            }
                            if (method === "GET" && path.startsWith("/volumes/")) {
                              return { status: 200, body: { Name: path.split("/").at(-1) } };
                            }
                            if (method === "POST" && path.startsWith("/containers/create")) {
                              containerCounter += 1;
                              const id = `cid-podman-${containerCounter}`;
                              createdPayloads.set(op, req);
                              return { status: 201, body: { Id: id } };
                            }
                            if (method === "POST" && path.endsWith("/start")) {
                              return { status: 204, body: null };
                            }
                            if (method === "POST" && path.endsWith("/wait")) {
                              return { status: 200, body: { StatusCode: 0 } };
                            }
                            if (method === "DELETE" && path.startsWith("/containers/")) {
                              return { status: 204, body: null };
                            }
                            if (method === "GET" && path.startsWith("/containers/")) {
                              return { status: 404, body: { message: "not found" } };
                            }
                            return { status: 200, body: {} };
                          });
                        }),
                      call: () => Effect.succeed({ status: 200, bytes: Buffer.alloc(0) }),
                      read: () => Effect.die("unused"),
                      events: () => Stream.empty,
                    } as unknown as DockerEngine.DockerConnection),
            }),
          );

          const derivedPaths = ContainerPaths.deriveContainerPaths({
            platform: "linux",
            stateDir: tmpRoot,
            runtimeDir: undefined,
          });
          const pathsLayer = Layer.succeed(ContainerPaths.ContainerPaths, derivedPaths);
          const toolsLayer = Layer.succeed(
            ContainerToolsVolume.ContainerToolsVolume,
            ContainerToolsVolume.ContainerToolsVolume.of({
              ensureToolsVolume: () =>
                Effect.succeed({ volumeName: "noli-tools-podman", arch: "arm64" as const }),
            }),
          );
          const runtimeLayer = ContainerRuntime.layer.pipe(
            Layer.provide(
              Layer.mergeAll(
                fakeEngineLayer,
                pathsLayer,
                toolsLayer,
                ServerSettings.layerTest({ dockerEngine: endpoint.socketPath }),
                NodeFileSystem.layer,
                Layer.succeed(HostProcess.Platform, "linux"),
                Layer.succeed(HostProcess.HomeDirectory, tmpRoot),
                Layer.succeed(HostProcess.Environment, {}),
              ),
            ),
          );

          const runtime = yield* ContainerRuntime.ContainerRuntime.pipe(
            Effect.provide(runtimeLayer),
          );

          // 1. Concurrent probes coalesce via single-flight and surface Podman + SELinux metadata.
          probeStarted = yield* Deferred.make<void>();
          probeGate = yield* Deferred.make<void>();
          const concurrentA = yield* Effect.forkChild(runtime.probeEngineStatus(0));
          yield* Deferred.await(probeStarted);
          const concurrentB = yield* Effect.forkChild(runtime.probeEngineStatus(0), {
            startImmediately: true,
          });
          yield* Deferred.succeed(probeGate, undefined);
          const [firstStatus, coalescedStatus] = yield* Effect.all([
            Fiber.join(concurrentA),
            Fiber.join(concurrentB),
          ]);
          probeStarted = null;
          probeGate = null;
          expect(firstStatus).toMatchObject({
            status: "ready",
            product: "linux",
            engineFamily: "podman",
            rootless: true,
            selinuxEnforcing: true,
            supportedWorkspaceModes: ["volume"],
          });
          expect(coalescedStatus).toMatchObject({
            status: "ready",
            engineFamily: "podman",
            supportedWorkspaceModes: ["volume"],
          });
          expect(probeVolumeCreates).toBe(1);

          // 2. Repeated probe & volume-mode connect reuse cached qualification (zero extra probes).
          const secondStatus = yield* runtime.probeEngineStatus(0);
          expect(secondStatus.status).toBe("ready");
          const connected = yield* runtime.connectEngine(podmanEngineId, {
            workspaceMode: "volume",
          });
          expect(connected.engineIdentity).toEqual({
            family: "podman",
            engineId: podmanEngineId,
          });
          expect(connected.supportedWorkspaceModes).toEqual(["volume"]);
          expect(probeVolumeCreates).toBe(1);

          // 3. bind_worktree is refused cleanly without re-probing when only volume mode is supported.
          const refusedBind = yield* Effect.exit(
            runtime.connectEngine(podmanEngineId, { workspaceMode: "bind_worktree" }),
          );
          expect(Exit.isFailure(refusedBind)).toBe(true);
          if (Exit.isFailure(refusedBind)) {
            const err = Cause.squash(refusedBind.cause);
            expect(err).toBeInstanceOf(ContainerEngineUnavailable);
            expect((err as ContainerEngineUnavailable).reason).toContain("SELinux");
          }
          expect(probeVolumeCreates).toBe(1);

          // 4. Engine disconnect invalidates the qualification cache so reconnection re-probes.
          connectFails = true;
          const downStatus = yield* runtime.probeEngineStatus(0);
          expect(downStatus.status).toBe("docker_stopped");
          connectFails = false;
          const recoveredStatus = yield* runtime.probeEngineStatus(0);
          expect(recoveredStatus.status).toBe("ready");
          expect(probeVolumeCreates).toBe(2);

          // 5. Thread container uses containerHostConfig (keep-id, :ro,Z) with threadMetadataPaths,
          //    and ephemeral inspect helper uses isolated helperMetadataPaths cleaned up on remove.
          const threadId = ThreadId.make("t-podman-selinux");
          const threadMeta = ContainerPaths.threadMetadataPaths(derivedPaths.stateDir, threadId);
          yield* Effect.promise(async () => {
            await NodeFSP.mkdir(NodePath.dirname(threadMeta.gitPointerPath), { recursive: true });
            await NodeFSP.writeFile(threadMeta.gitPointerPath, "gitdir: /noli/gitdir\n", {
              mode: 0o444,
            });
          });

          const createdWork = yield* runtime.createAndStartContainer({
            threadId,
            projectId: ProjectId.make("p-podman"),
            generation: 1,
            image: ContainerRuntime.DEFAULT_CONTAINER_IMAGE,
            workspaceMode: "volume",
            worktreePath: null,
            workspaceVolume: ContainerRuntime.workspaceVolumeName(threadId),
            workspaceSeededAt: "2027-01-01T00:00:00.000Z",
            expectedEngineId: podmanEngineId,
            hostGitPointerFile: threadMeta.gitPointerPath,
            hostObjectsDir: null,
            baseCommit: "0".repeat(40),
            caPem: "-----BEGIN CERTIFICATE-----\ntest\n-----END CERTIFICATE-----\n",
          });
          expect(createdWork.engineId).toBe(podmanEngineId);

          const workHostConfig = createdPayloads.get("createThreadContainer")?.HostConfig as Record<
            string,
            unknown
          >;
          expect(workHostConfig.UsernsMode).toBe("keep-id");
          const workBinds = (workHostConfig.Binds as ReadonlyArray<string>) ?? [];
          expect(workBinds.length).toBeGreaterThanOrEqual(4);
          for (const bind of workBinds) {
            expect(bind.endsWith(":ro,Z")).toBe(true);
            expect(bind.startsWith(`${threadMeta.directory}${NodePath.sep}`)).toBe(true);
            expect(bind.includes(`${NodePath.sep}helpers${NodePath.sep}`)).toBe(false);
          }
          const workMounts =
            (workHostConfig.Mounts as ReadonlyArray<Record<string, unknown>>) ?? [];
          expect(workMounts.some((m) => m.Type === "bind")).toBe(false);

          const inspectHelper = yield* runtime.createAndStartWorkspaceInspectContainer({
            threadId,
            image: ContainerRuntime.DEFAULT_CONTAINER_IMAGE,
            gitdirVolume: ContainerRuntime.gitdirVolumeName(threadId),
            workspaceVolume: ContainerRuntime.workspaceVolumeName(threadId),
            worktreePath: null,
            hostObjectsDir: null,
            hostGitPointerFile: threadMeta.gitPointerPath,
            expectedEngineId: podmanEngineId,
          });
          expect(inspectHelper.helperMetadataDir).toBeDefined();
          expect(NodeFS.existsSync(inspectHelper.helperMetadataDir!)).toBe(true);

          const inspectHostConfig = createdPayloads.get("createWorkspaceInspectContainer")
            ?.HostConfig as Record<string, unknown>;
          expect(inspectHostConfig.UsernsMode).toBe("keep-id");
          const inspectBinds = (inspectHostConfig.Binds as ReadonlyArray<string>) ?? [];
          expect(inspectBinds.length).toBe(3);
          for (const bind of inspectBinds) {
            expect(bind.endsWith(":ro,Z")).toBe(true);
            expect(bind.startsWith(`${inspectHelper.helperMetadataDir!}${NodePath.sep}`)).toBe(
              true,
            );
            // Helper MUST NOT mount the running thread container's metadata files.
            expect(bind.startsWith(`${threadMeta.passwdPath}:`)).toBe(false);
            expect(bind.startsWith(`${threadMeta.gitPointerPath}:`)).toBe(false);
          }

          yield* runtime.removeContainer(inspectHelper.containerId, podmanEngineId);
          expect(NodeFS.existsSync(inspectHelper.helperMetadataDir!)).toBe(false);
          expect(NodeFS.existsSync(threadMeta.passwdPath)).toBe(true);

          // 6. A refused Podman engine (e.g. forwarded socket whose probe volume does not appear locally)
          //    maps to non-polled `broker_error` (NOT `docker_stopped`) and caches the refusal so
          //    repeated status probes perform zero extra probe volume writes until invalidated.
          probeAppearsLocally = false;
          yield* runtime.invalidateEngineCache!();
          const refusedFirst = yield* runtime.probeEngineStatus(0);
          expect(refusedFirst.status).toBe("broker_error");
          const probesAfterRefusal = probeVolumeCreates;
          const refusedCached = yield* runtime.probeEngineStatus(0);
          expect(refusedCached.status).toBe("broker_error");
          expect(probeVolumeCreates).toBe(probesAfterRefusal);

          // Explicit cache invalidation (e.g. retryEngine) re-probes and recovers once local again.
          probeAppearsLocally = true;
          yield* runtime.invalidateEngineCache!();
          const recoveredAgain = yield* runtime.probeEngineStatus(0);
          expect(recoveredAgain.status).toBe("ready");
          expect(probeVolumeCreates).toBe(probesAfterRefusal + 1);

          // 7. Transient transport drop and HTTP 500 during provePodmanStore surface as
          //    `docker_stopped` (so ContainerEngineWatch resumes polling) and are NOT cached.
          yield* runtime.invalidateEngineCache!();
          probeCreateMode = "transport_error";
          const transportDrop = yield* runtime.probeEngineStatus(0);
          expect(transportDrop.status).toBe("docker_stopped");
          const probesAfterTransportDrop = probeVolumeCreates;
          probeCreateMode = "ok";
          const afterTransportDrop = yield* runtime.probeEngineStatus(0);
          expect(afterTransportDrop.status).toBe("ready");
          expect(probeVolumeCreates).toBe(probesAfterTransportDrop + 1);

          yield* runtime.invalidateEngineCache!();
          probeCreateMode = "http_500";
          const http500 = yield* runtime.probeEngineStatus(0);
          expect(http500.status).toBe("docker_stopped");
          const probesAfter500 = probeVolumeCreates;
          probeCreateMode = "ok";
          const after500 = yield* runtime.probeEngineStatus(0);
          expect(after500.status).toBe("ready");
          expect(probeVolumeCreates).toBe(probesAfter500 + 1);
        }),
      ),
  );
});
