// oxlint-disable effecttsgo/node-builtin-import -- generates cryptographically random one-use push_id tokens and checks host pre-push hook scripts.
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";

import type { ThreadId } from "@noli/contracts/baseSchemas";
import * as HostProcess from "@noli/shared/HostProcess";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import { GitCredentialHelpers } from "../vcs/VcsProcess.ts";
import * as ContainerGit from "./ContainerGit.ts";
import * as ContainerGitCredentials from "./ContainerGitCredentials.ts";
import type {
  ContainerGitAuthBinding,
  ContainerGitAuthDecision,
  ContainerGitAuthInput,
  ContainerGitPushResultInput,
  ContainerGitPushResultOutcome,
} from "./ContainerIngress.ts";
import * as ContainerStore from "./ContainerStore.ts";

const DEFAULT_BRANCH_CACHE_TTL_MS = 10 * 60_000;
const LS_REMOTE_TIMEOUT = Duration.seconds(5);
const PENDING_PUSH_TTL_MS = 5 * 60_000;
const MAX_PENDING_PUSHES = 512;
const MAX_REF_UPDATES = 200;
const CONTAINER_GIT_GATEWAY_BASE = "http://127.0.0.1:18082/git";

interface PendingPushToken {
  readonly threadId: ThreadId;
  readonly generation: number;
  readonly repository: string;
  readonly authorizedRefs: ReadonlyMap<string, "create" | "update">;
  readonly expiresAtMs: number;
}

interface CachedDefaultBranch {
  readonly branch: string;
  readonly expiresAtMs: number;
}

/** Validates Git branch ref names under `refs/heads/` matching Broker v2 & check-ref-format rules. */
export const isValidContainerPushBranchRef = (refName: string): boolean => {
  if (
    !refName.startsWith("refs/heads/") ||
    refName.length <= "refs/heads/".length ||
    refName.length > 1024
  ) {
    return false;
  }
  if (
    refName.endsWith("/") ||
    refName.endsWith(".") ||
    refName.includes("..") ||
    refName.includes("@{") ||
    refName.includes("//")
  ) {
    return false;
  }
  for (let i = 0; i < refName.length; i += 1) {
    const code = refName.charCodeAt(i);
    if (code <= 0x20 || code === 0x7f) return false;
    const ch = refName[i]!;
    if (
      ch === "~" ||
      ch === "^" ||
      ch === ":" ||
      ch === "?" ||
      ch === "*" ||
      ch === "[" ||
      ch === "\\"
    ) {
      return false;
    }
  }
  for (const segment of refName.split("/")) {
    if (
      segment.length === 0 ||
      segment.startsWith(".") ||
      segment.endsWith(".") ||
      segment.endsWith(".lock")
    ) {
      return false;
    }
  }
  return true;
};

/**
 * Builds the `GIT_CONFIG_*` environment variables that route every host remote (both HTTPS and
 * SSH/SCP forms) strictly through the container's Smart-HTTP gateway (`http://127.0.0.1:18082/git/<host>/`),
 * disable signing and in-container credential helpers, and pass commit author identity (Server v2 §6.3).
 */
export const buildContainerGitConfigEnv = (input: {
  readonly remotes: ReadonlyArray<ContainerGit.HostGitRemoteDescriptor>;
  readonly userName?: string | null | undefined;
  readonly userEmail?: string | null | undefined;
}): Record<string, string> => {
  const entries: Array<readonly [string, string]> = [
    ["safe.directory", "/workspace"],
    ["core.fsmonitor", "false"],
    ["commit.gpgsign", "false"],
    ["tag.gpgsign", "false"],
    ["credential.helper", ""],
  ];

  const hosts = new Set<string>();
  const sshPrefixes = new Set<string>();
  for (const remote of input.remotes) {
    hosts.add(remote.host.toLowerCase());
    if (remote.rawSshPrefix !== undefined && remote.rawSshPrefix.length > 0) {
      sshPrefixes.add(remote.rawSshPrefix);
    }
  }

  for (const host of [...hosts].toSorted()) {
    const gatewayPrefix = `${CONTAINER_GIT_GATEWAY_BASE}/${host}/`;
    entries.push([`url.${gatewayPrefix}.insteadOf`, `https://${host}/`]);
    entries.push([`url.${gatewayPrefix}.insteadOf`, `http://${host}/`]);
    entries.push([`url.${gatewayPrefix}.insteadOf`, `ssh://git@${host}/`]);
    entries.push([`url.${gatewayPrefix}.insteadOf`, `ssh://${host}/`]);
    entries.push([`url.${gatewayPrefix}.insteadOf`, `git://${host}/`]);
    entries.push([`url.${gatewayPrefix}.insteadOf`, `git@${host}:`]);
  }
  for (const prefix of [...sshPrefixes].toSorted()) {
    const match = /^(?:[^@\s/:]+@)?([A-Za-z0-9.-]+):$/.exec(prefix);
    if (match === null) continue;
    const host = match[1]!.toLowerCase();
    if (prefix === `git@${host}:`) continue;
    entries.push([`url.${CONTAINER_GIT_GATEWAY_BASE}/${host}/.insteadOf`, prefix]);
  }

  if (input.userName && input.userName.trim().length > 0) {
    entries.push(["user.name", input.userName.trim()]);
  }
  if (input.userEmail && input.userEmail.trim().length > 0) {
    entries.push(["user.email", input.userEmail.trim()]);
  }

  const out: Record<string, string> = {
    GIT_CONFIG_COUNT: String(entries.length),
    GIT_TERMINAL_PROMPT: "0",
  };
  for (let i = 0; i < entries.length; i += 1) {
    const [key, value] = entries[i]!;
    out[`GIT_CONFIG_KEY_${i}`] = key;
    out[`GIT_CONFIG_VALUE_${i}`] = value;
  }
  return out;
};

/** Distinct lowercase Git remote hostnames (gateway-only; NEVER allowed via generic CONNECT). */
export const gitHostsFromRemotes = (
  remotes: ReadonlyArray<ContainerGit.HostGitRemoteDescriptor>,
): ReadonlyArray<string> =>
  Array.from(new Set(remotes.map((remote) => remote.host.toLowerCase()))).toSorted();

export type HostPushHookCheck =
  | { readonly blocked: false }
  | {
      readonly blocked: true;
      readonly isLfs: boolean;
      readonly hookPath: string;
      readonly reason?: string | undefined;
    };

/**
 * Inspects a host repo's resolved `pre-push` hook path (from `git rev-parse --git-path hooks/pre-push`).
 * Fails closed on any non-ENOENT error so secret-scanning or LFS hooks are never silently bypassed (§6.4).
 */
export const inspectHostPrePushHookPath = async (
  resolvedHookPath: string,
  platform: NodeJS.Platform = "linux",
): Promise<HostPushHookCheck> => {
  const trimmed = resolvedHookPath.trim();
  if (trimmed === "/dev/null" || trimmed.toLowerCase() === "nul") {
    return { blocked: false };
  }
  try {
    const st = await NodeFSP.stat(trimmed);
    if (!st.isFile()) return { blocked: false };
    if (platform !== "win32") {
      try {
        await NodeFSP.access(trimmed, NodeFS.constants.X_OK);
      } catch (err) {
        const code = (err as NodeJS.ErrnoException | null)?.code;
        if (code === "EACCES" || code === "ENOENT") {
          return { blocked: false };
        }
        return {
          blocked: true,
          isLfs: false,
          hookPath: trimmed,
          reason: "Could not verify execute permissions on host pre-push hook.",
        };
      }
    }
    const snippet = await NodeFSP.readFile(trimmed, "utf8").catch(() => "");
    const isLfs = /\bgit[- ]lfs\b/i.test(snippet);
    return { blocked: true, isLfs, hookPath: trimmed };
  } catch (err) {
    const code = (err as NodeJS.ErrnoException | null)?.code;
    if (code === "ENOENT" || code === "ENOTDIR") {
      return { blocked: false };
    }
    return {
      blocked: true,
      isLfs: false,
      hookPath: trimmed,
      reason: "Could not inspect host pre-push hook.",
    };
  }
};

/** Inspects host repo's `pre-push` hook path; detects Git LFS hooks for a specific message (§6.4). */
export const inspectHostPrePushHook = async (
  projectRootPath: string,
  commonDir: string,
  configuredHooksPath: string | null,
  platform: NodeJS.Platform = "linux",
): Promise<HostPushHookCheck> => {
  if (configuredHooksPath === "/dev/null") return { blocked: false };
  const hooksDir =
    configuredHooksPath !== null && configuredHooksPath.trim().length > 0
      ? NodePath.resolve(projectRootPath, configuredHooksPath.trim())
      : NodePath.join(commonDir, "hooks");
  return inspectHostPrePushHookPath(NodePath.join(hooksDir, "pre-push"), platform);
};

export interface PreparedContainerGitContext {
  readonly remotes: ReadonlyArray<ContainerGit.HostGitRemoteDescriptor>;
  readonly gitHosts: ReadonlyArray<string>;
  readonly gitConfigEnv: Readonly<Record<string, string>>;
  readonly binding: ContainerGitAuthBinding;
}

export interface ActiveContainerGitEnv {
  readonly remotes: ReadonlyArray<ContainerGit.HostGitRemoteDescriptor>;
  readonly gitHosts: ReadonlyArray<string>;
  readonly gitConfigEnv: Readonly<Record<string, string>>;
}

export class ContainerGitAuthz extends Context.Service<
  ContainerGitAuthz,
  {
    /**
     * Reads host remotes + user identity from `projectRootPath` (never from container config),
     * and returns the gateway-only `gitHosts`, `GIT_CONFIG_*` env vars, and the `ContainerIngress`
     * authorization + push-result binding for `(threadId, generation)`.
     */
    readonly prepareForThread: (input: {
      readonly threadId: ThreadId;
      readonly generation: number;
      readonly projectRootPath: string;
    }) => Effect.Effect<PreparedContainerGitContext>;
    /** Returns cached `gitConfigEnv` + `remotes` for a thread (avoiding 3x git spawns per VCS op). */
    readonly getActiveGitContext: (input: {
      readonly threadId: ThreadId;
      readonly projectRootPath: string;
    }) => Effect.Effect<ActiveContainerGitEnv>;
    /** Resolves the upstream default branch name for a host project root (cached 10 min). */
    readonly resolveDefaultBranch: (
      projectRootPath: string,
      remoteName?: string,
    ) => Effect.Effect<string | null>;
    /** Invalidates pending one-use push tokens for a stopped/detached thread. */
    readonly clearThreadTokens: (threadId: ThreadId) => Effect.Effect<void>;
  }
>()("noli/containers/ContainerGitAuthz") {}

const make = Effect.gen(function* () {
  const hostPlatform = yield* HostProcess.Platform;
  const store = yield* ContainerStore.ContainerStore;
  const git = yield* ContainerGit.ContainerGit;
  const credentials = yield* ContainerGitCredentials.ContainerGitCredentials;
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const credentialHelpers = yield* Effect.serviceOption(GitCredentialHelpers);

  const defaultBranchCache = new Map<string, CachedDefaultBranch>();
  const pendingPushes = new Map<string, PendingPushToken>();
  const activeContextCache = new Map<
    string,
    {
      readonly projectRootPath: string;
      readonly context: ActiveContainerGitEnv;
      readonly expiresAtMs: number;
    }
  >();
  const ACTIVE_CONTEXT_TTL_MS = 60_000;

  const runHostGitQuick = Effect.fnUntraced(function* (
    projectRootPath: string,
    args: ReadonlyArray<string>,
    timeout: Duration.Input = LS_REMOTE_TIMEOUT,
    withCredentials = false,
  ) {
    return yield* Effect.scoped(
      Effect.gen(function* () {
        const extraConfigArgs: Array<string> = [];
        if (withCredentials) {
          const helperFn = Option.getOrNull(credentialHelpers);
          const helperConfig =
            helperFn !== null
              ? yield* helperFn(projectRootPath).pipe(Effect.orElseSucceed(() => []))
              : [];
          for (const [k, v] of helperConfig) {
            extraConfigArgs.push("-c", `${k}=${v}`);
          }
        }
        const handle = yield* spawner.spawn(
          ChildProcess.make("git", ["-C", projectRootPath, ...extraConfigArgs, ...args], {
            cwd: projectRootPath,
            extendEnv: true,
            env: { GIT_TERMINAL_PROMPT: "0", GIT_ASKPASS: "false" },
            stdin: "ignore",
            stdout: "pipe",
            stderr: "ignore",
          }),
        );
        const [stdout, exitCode] = yield* Effect.all(
          [handle.stdout.pipe(Stream.decodeText(), Stream.mkString), handle.exitCode],
          { concurrency: 2 },
        );
        return exitCode === 0 ? stdout.trim() : null;
      }),
    ).pipe(
      Effect.timeoutOption(timeout),
      Effect.map(Option.getOrNull),
      Effect.orElseSucceed(() => null),
    );
  });

  const resolveDefaultBranch = Effect.fn("ContainerGitAuthz.resolveDefaultBranch")(function* (
    projectRootPath: string,
    remoteName = "origin",
  ) {
    const cacheKey = `${projectRootPath}\0${remoteName}`;
    const nowMs = yield* Clock.currentTimeMillis;
    const cached = defaultBranchCache.get(cacheKey);
    if (cached !== undefined && cached.expiresAtMs > nowMs) {
      return cached.branch;
    }

    // 1. Ask upstream via `ls-remote --symref` from the host project root using forge helpers (5s limit).
    const lsOut = yield* runHostGitQuick(
      projectRootPath,
      ["ls-remote", "--symref", "--", remoteName, "HEAD"],
      LS_REMOTE_TIMEOUT,
      true,
    );
    if (lsOut !== null) {
      for (const line of lsOut.split("\n")) {
        const match = /^ref:\s+refs\/heads\/(\S+)\s+HEAD$/.exec(line.trim());
        if (match !== null && match[1] !== undefined) {
          defaultBranchCache.set(cacheKey, {
            branch: match[1],
            expiresAtMs: nowMs + DEFAULT_BRANCH_CACHE_TTL_MS,
          });
          return match[1];
        }
      }
    }

    // 2. Fallback to host `<remote>/HEAD` symbolic ref.
    const symOut = yield* runHostGitQuick(
      projectRootPath,
      ["symbolic-ref", "--quiet", `refs/remotes/${remoteName}/HEAD`],
      Duration.seconds(2),
    );
    const prefix = `refs/remotes/${remoteName}/`;
    if (symOut !== null && symOut.startsWith(prefix)) {
      const branch = symOut.slice(prefix.length).trim();
      if (branch.length > 0) {
        defaultBranchCache.set(cacheKey, {
          branch,
          expiresAtMs: nowMs + DEFAULT_BRANCH_CACHE_TTL_MS,
        });
        return branch;
      }
    }

    return null;
  });

  const prunePendingPushes = (nowMs: number) => {
    for (const [id, entry] of pendingPushes) {
      if (entry.expiresAtMs <= nowMs) pendingPushes.delete(id);
    }
    while (pendingPushes.size >= MAX_PENDING_PUSHES) {
      const oldest = pendingPushes.keys().next().value;
      if (oldest === undefined) break;
      pendingPushes.delete(oldest);
    }
  };

  const evaluateGitAuth = Effect.fn("ContainerGitAuthz.evaluateGitAuth")(function* (input: {
    readonly req: ContainerGitAuthInput;
    readonly expectedThreadId: ThreadId;
    readonly expectedGeneration: number;
    readonly projectRootPath: string;
    readonly remotesByNormalizedRepo: ReadonlyMap<string, ContainerGit.HostGitRemoteDescriptor>;
  }): Effect.fn.Return<ContainerGitAuthDecision> {
    const { req } = input;
    // 1. Thread and generation match the bound socket.
    if (req.threadId !== input.expectedThreadId || req.generation !== input.expectedGeneration) {
      return {
        allowed: false,
        denyStatus: 403,
        denyReason: "container git authorization identity mismatch",
      };
    }

    // 2. Repository identity must belong to the host project's configured remotes.
    const repoKey = ContainerGit.canonicalizeGitRepositoryIdentity(req.host, req.repoPath);
    const matchedRemote = input.remotesByNormalizedRepo.get(repoKey);
    if (matchedRemote === undefined) {
      return {
        allowed: false,
        denyStatus: 403,
        denyReason: `Repository ${repoKey} is not an allowed remote of this project.`,
      };
    }

    // Fetch is allowed once repository membership is verified.
    if (!req.isPush) {
      const injectHeaders = yield* credentials.resolveHeaders({
        projectRootPath: input.projectRootPath,
        host: matchedRemote.host,
        repoPath: matchedRemote.repoPath,
      });
      return {
        allowed: true,
        ...(injectHeaders === null ? {} : { injectHeaders }),
        stripHeaders: ["authorization", "cookie"],
      };
    }

    // Bare `0000` probe is allowed after repository membership check (no push_id, no upstream dial).
    if (req.isProbe) {
      return { allowed: true };
    }

    // Smart-HTTP push ref discovery (`GET /info/refs?service=git-receive-pack`): verify repository
    // membership and inject upstream credentials without minting a one-use push_id (P0-4/P0-5).
    const explicitPost = req.method?.toUpperCase() === "POST" || req.isInfoRefs === false;
    const pathWithoutQuery = req.path?.split("?", 1)[0];
    const isReceivePackDiscovery =
      !explicitPost &&
      (req.isInfoRefs === true ||
        req.method?.toUpperCase() === "GET" ||
        pathWithoutQuery?.endsWith("/info/refs") === true ||
        (req.method === undefined && req.isInfoRefs === undefined && req.refUpdates.length === 0));
    if (isReceivePackDiscovery) {
      const injectHeaders = yield* credentials.resolveHeaders({
        projectRootPath: input.projectRootPath,
        host: matchedRemote.host,
        repoPath: matchedRemote.repoPath,
      });
      return {
        allowed: true,
        ...(injectHeaders === null ? {} : { injectHeaders }),
        stripHeaders: ["authorization", "cookie"],
      };
    }

    // 3. Push options and ref count bounds fail fast before invoking host git ls-remote.
    if (req.pushOptions.length > 0) {
      return {
        allowed: false,
        denyStatus: 403,
        denyReason: "Git push options are not allowed from containers.",
      };
    }
    if (req.refUpdates.length === 0 || req.refUpdates.length > MAX_REF_UPDATES) {
      return {
        allowed: false,
        denyStatus: 403,
        denyReason: "Push must contain between 1 and 200 branch ref updates.",
      };
    }

    // 4. Push only: default branch MUST be known before any credential lookup.
    const defaultBranch = yield* resolveDefaultBranch(input.projectRootPath, matchedRemote.name);
    if (defaultBranch === null) {
      return {
        allowed: false,
        denyStatus: 403,
        denyReason: "default_branch_unknown",
      };
    }

    const defaultBranchRef = `refs/heads/${defaultBranch}`;
    const authorizedRefs = new Map<string, "create" | "update">();
    for (const update of req.refUpdates) {
      if (update.kind === "delete") {
        return {
          allowed: false,
          denyStatus: 403,
          denyReason: "Deleting remote branches is not allowed from containers.",
        };
      }
      if (!isValidContainerPushBranchRef(update.ref)) {
        return {
          allowed: false,
          denyStatus: 403,
          denyReason: `Ref ${update.ref} is not an allowed branch ref under refs/heads/.`,
        };
      }
      if (update.ref === defaultBranchRef) {
        return {
          allowed: false,
          denyStatus: 403,
          denyReason: `Pushing to the default branch (${defaultBranch}) is not allowed from containers.`,
        };
      }
      // 5. Ownership check: create is allowed (recorded ONLY on confirmed push result);
      //    update requires a confirmed row in container_pushed_refs.
      if (update.kind === "update") {
        const owned = yield* store.hasConfirmedPushRef({
          threadId: req.threadId,
          repository: repoKey,
          refName: update.ref,
        });
        if (!owned) {
          return {
            allowed: false,
            denyStatus: 403,
            denyReason: `Cannot update existing upstream branch ${update.ref} not created by this container thread. Import commits and push from the Host.`,
          };
        }
      }
      authorizedRefs.set(update.ref, update.kind);
    }

    // 6. Refuse push if host repository defines an executable pre-push hook (specific LFS message).
    // Resolve via `git rev-parse --git-path hooks/pre-push` so `core.hooksPath` & `~/` expand properly,
    // and fail CLOSED on any git/stat error or timeout (Server v2 §6.4 step 6).
    const hookPathRaw = yield* runHostGitQuick(
      input.projectRootPath,
      ["rev-parse", "--git-path", "hooks/pre-push"],
      Duration.seconds(2),
    );
    if (hookPathRaw === null || hookPathRaw.length === 0) {
      return {
        allowed: false,
        denyStatus: 403,
        denyReason:
          "Could not verify host pre-push hooks for this repository. Import commits and push from the Host.",
      };
    }
    const resolvedHookPath =
      hookPathRaw === "/dev/null"
        ? "/dev/null"
        : NodePath.resolve(input.projectRootPath, hookPathRaw);
    const hookCheck = yield* Effect.promise(() =>
      inspectHostPrePushHookPath(resolvedHookPath, hostPlatform),
    );
    if (hookCheck.blocked) {
      return {
        allowed: false,
        denyStatus: 403,
        denyReason:
          hookCheck.reason ??
          (hookCheck.isLfs
            ? "This repository uses a Git LFS pre-push hook that cannot run inside containers. Import commits and push from the Host."
            : "This repository has a host pre-push hook that cannot run inside containers. Import commits and push from the Host."),
      };
    }

    // All policy checks passed — look up credentials and issue one-use push_id (Addendum #6).
    const injectHeaders = yield* credentials.resolveHeaders({
      projectRootPath: input.projectRootPath,
      host: matchedRemote.host,
      repoPath: matchedRemote.repoPath,
    });
    const nowMs = yield* Clock.currentTimeMillis;
    prunePendingPushes(nowMs);
    const pushId = NodeCrypto.randomBytes(20).toString("base64url");
    pendingPushes.set(pushId, {
      threadId: req.threadId,
      generation: req.generation,
      repository: repoKey,
      authorizedRefs,
      expiresAtMs: nowMs + PENDING_PUSH_TTL_MS,
    });

    return {
      allowed: true,
      pushId,
      ...(injectHeaders === null ? {} : { injectHeaders }),
      stripHeaders: ["authorization", "cookie"],
    };
  });

  const handlePushResult = Effect.fn("ContainerGitAuthz.handlePushResult")(function* (
    input: ContainerGitPushResultInput,
  ): Effect.fn.Return<ContainerGitPushResultOutcome> {
    const nowMs = yield* Clock.currentTimeMillis;
    const pending = pendingPushes.get(input.pushId);
    // Always consume one-use push_id immediately to prevent replays.
    pendingPushes.delete(input.pushId);
    if (pending === undefined || pending.expiresAtMs <= nowMs) {
      return { ok: false, error: "invalid or expired push_id" };
    }
    if (pending.threadId !== input.threadId || pending.generation !== input.generation) {
      return { ok: false, error: "push_id identity mismatch" };
    }

    const toPersist: Array<{ readonly refName: string; readonly oid: string }> = [];
    for (const confirmed of input.confirmedRefs) {
      if (confirmed.kind !== "create" && confirmed.kind !== "update") continue;
      if (!pending.authorizedRefs.has(confirmed.ref)) continue;
      toPersist.push({ refName: confirmed.ref, oid: confirmed.new_oid });
    }
    if (toPersist.length > 0) {
      const confirmedAt = DateTime.formatIso(yield* DateTime.now);
      yield* store.recordConfirmedPushRefs({
        threadId: pending.threadId,
        repository: pending.repository,
        refs: toPersist,
        confirmedAt,
      });
    }
    return { ok: true };
  });

  const prepareForThread = Effect.fn("ContainerGitAuthz.prepareForThread")(function* (input: {
    readonly threadId: ThreadId;
    readonly generation: number;
    readonly projectRootPath: string;
  }) {
    const [remotes, userName, userEmail] = yield* Effect.all([
      git.readHostRemotes(input.projectRootPath).pipe(Effect.orElseSucceed(() => [])),
      runHostGitQuick(input.projectRootPath, ["config", "--get", "user.name"], Duration.seconds(2)),
      runHostGitQuick(
        input.projectRootPath,
        ["config", "--get", "user.email"],
        Duration.seconds(2),
      ),
    ]);

    const remotesByNormalizedRepo = new Map<string, ContainerGit.HostGitRemoteDescriptor>();
    for (const remote of remotes) {
      if (!remotesByNormalizedRepo.has(remote.normalizedRepo)) {
        remotesByNormalizedRepo.set(remote.normalizedRepo, remote);
      }
    }

    const gitHosts = gitHostsFromRemotes(remotes);
    const gitConfigEnv = buildContainerGitConfigEnv({ remotes, userName, userEmail });

    const binding: ContainerGitAuthBinding = {
      generation: input.generation,
      authorizeGit: (req) =>
        evaluateGitAuth({
          req,
          expectedThreadId: input.threadId,
          expectedGeneration: input.generation,
          projectRootPath: input.projectRootPath,
          remotesByNormalizedRepo,
        }),
      recordPushResult: (req) => handlePushResult(req),
    };

    const nowMs = yield* Clock.currentTimeMillis;
    activeContextCache.set(input.threadId, {
      projectRootPath: input.projectRootPath,
      context: { remotes, gitHosts, gitConfigEnv },
      expiresAtMs: nowMs + ACTIVE_CONTEXT_TTL_MS,
    });

    return {
      remotes,
      gitHosts,
      gitConfigEnv,
      binding,
    } satisfies PreparedContainerGitContext;
  });

  const getActiveGitContext = Effect.fn("ContainerGitAuthz.getActiveGitContext")(function* (input: {
    readonly threadId: ThreadId;
    readonly projectRootPath: string;
  }) {
    const nowMs = yield* Clock.currentTimeMillis;
    const cached = activeContextCache.get(input.threadId);
    if (
      cached !== undefined &&
      cached.projectRootPath === input.projectRootPath &&
      cached.expiresAtMs > nowMs
    ) {
      return cached.context;
    }
    const [remotes, userName, userEmail] = yield* Effect.all([
      git.readHostRemotes(input.projectRootPath).pipe(Effect.orElseSucceed(() => [])),
      runHostGitQuick(input.projectRootPath, ["config", "--get", "user.name"], Duration.seconds(2)),
      runHostGitQuick(
        input.projectRootPath,
        ["config", "--get", "user.email"],
        Duration.seconds(2),
      ),
    ]);
    const gitHosts = gitHostsFromRemotes(remotes);
    const gitConfigEnv = buildContainerGitConfigEnv({ remotes, userName, userEmail });
    const context: ActiveContainerGitEnv = { remotes, gitHosts, gitConfigEnv };
    activeContextCache.set(input.threadId, {
      projectRootPath: input.projectRootPath,
      context,
      expiresAtMs: nowMs + ACTIVE_CONTEXT_TTL_MS,
    });
    return context;
  });

  const clearThreadTokens = Effect.fn("ContainerGitAuthz.clearThreadTokens")((threadId: ThreadId) =>
    Effect.sync(() => {
      activeContextCache.delete(threadId);
      for (const [pushId, entry] of pendingPushes) {
        if (entry.threadId === threadId) pendingPushes.delete(pushId);
      }
    }),
  );

  return ContainerGitAuthz.of({
    prepareForThread,
    getActiveGitContext,
    resolveDefaultBranch,
    clearThreadTokens,
  });
});

export const layer = Layer.effect(ContainerGitAuthz, make);
