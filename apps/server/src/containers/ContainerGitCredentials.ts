import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Stream from "effect/Stream";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import * as ServerSettings from "../serverSettings.ts";
import { GitCredentialHelpers } from "../vcs/VcsProcess.ts";

const CREDENTIAL_TTL_MS = 60_000;
const CREDENTIAL_FILL_TIMEOUT = Duration.seconds(5);
const MAX_CACHE_ENTRIES = 128;

export interface ContainerGitCredential {
  readonly username: string;
  readonly password: string;
  readonly authHeader: string;
}

interface CachedCredential {
  readonly credential: ContainerGitCredential | null;
  readonly expiresAtMs: number;
}

export const parseGitCredentialOutput = (raw: string): ContainerGitCredential | null => {
  let username: string | null = null;
  let password: string | null = null;
  for (const line of raw.split(/\r?\n/)) {
    const eq = line.indexOf("=");
    if (eq <= 0) continue;
    const key = line.slice(0, eq).trim();
    const val = line.slice(eq + 1);
    if (key === "username") username = val;
    else if (key === "password") password = val;
  }
  if (username === null && password === null) return null;
  const user = username ?? "";
  const pass = password ?? "";
  if (pass.length === 0 && user.length === 0) return null;
  const authHeader = `Basic ${Buffer.from(`${user}:${pass}`, "utf8").toString("base64")}`;
  return { username: user, password: pass, authHeader };
};

export class ContainerGitCredentials extends Context.Service<
  ContainerGitCredentials,
  {
    /**
     * Resolves HTTPS Git credentials from the host project root using `git credential fill`
     * with Noli's bound forge helpers. Cached in memory for at most 60s; never persisted or logged.
     */
    readonly resolveHeaders: (input: {
      readonly projectRootPath: string;
      readonly host: string;
      readonly repoPath: string;
    }) => Effect.Effect<Readonly<Record<string, string>> | null>;
    /** Drops cached credentials for a host (or all hosts) on HTTP 401 or account changes. */
    readonly invalidate: (host?: string) => Effect.Effect<void>;
  }
>()("noli/containers/ContainerGitCredentials") {}

const make = Effect.gen(function* () {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const credentialHelpers = yield* Effect.serviceOption(GitCredentialHelpers);
  const serverSettings = yield* Effect.serviceOption(ServerSettings.ServerSettingsService);
  const cache = new Map<string, CachedCredential>();

  // Invalidate cached host credentials whenever settings/accounts change.
  if (Option.isSome(serverSettings)) {
    const changes = yield* serverSettings.value.subscribeChanges;
    yield* Stream.runForEach(changes, () => Effect.sync(() => cache.clear())).pipe(
      Effect.ignoreCause,
      Effect.forkScoped,
    );
  }

  const cacheKey = (projectRootPath: string, host: string, repoPath: string): string =>
    `${projectRootPath}\0${host.toLowerCase()}\0${repoPath}`;

  const pruneExpired = (nowMs: number) => {
    for (const [key, entry] of cache) {
      if (entry.expiresAtMs <= nowMs) cache.delete(key);
    }
    while (cache.size >= MAX_CACHE_ENTRIES) {
      const oldest = cache.keys().next().value;
      if (oldest === undefined) break;
      cache.delete(oldest);
    }
  };

  const resolveHeaders = Effect.fn("ContainerGitCredentials.resolveHeaders")(function* (input: {
    readonly projectRootPath: string;
    readonly host: string;
    readonly repoPath: string;
  }) {
    if (
      /[\r\n\0]/.test(input.host) ||
      /[\r\n\0]/.test(input.repoPath) ||
      input.host.trim().length === 0
    ) {
      return null;
    }
    const normalizedHost = input.host.trim().toLowerCase();
    const key = cacheKey(input.projectRootPath, normalizedHost, input.repoPath);
    const nowMs = yield* Clock.currentTimeMillis;
    const cached = cache.get(key);
    if (cached !== undefined && cached.expiresAtMs > nowMs) {
      return cached.credential === null ? null : { authorization: cached.credential.authHeader };
    }

    const stdinPayload = `protocol=https\nhost=${normalizedHost}\npath=${input.repoPath}\n\n`;
    const output = yield* Effect.scoped(
      Effect.gen(function* () {
        const helperFn = Option.getOrNull(credentialHelpers);
        const helperConfig =
          helperFn !== null
            ? yield* helperFn(input.projectRootPath).pipe(Effect.orElseSucceed(() => []))
            : [];

        const gitArgs: Array<string> = ["-C", input.projectRootPath];
        for (const [k, v] of helperConfig) {
          gitArgs.push("-c", `${k}=${v}`);
        }
        gitArgs.push("credential", "fill");

        const handle = yield* spawner.spawn(
          ChildProcess.make("git", gitArgs, {
            cwd: input.projectRootPath,
            extendEnv: true,
            env: {
              GIT_TERMINAL_PROMPT: "0",
              GIT_ASKPASS: "false",
            },
            stdin: {
              stream: Stream.encodeText(Stream.make(stdinPayload)),
              endOnDone: true,
            },
            stdout: "pipe",
            stderr: "ignore",
          }),
        );
        const [stdout, exitCode] = yield* Effect.all(
          [handle.stdout.pipe(Stream.decodeText(), Stream.mkString), handle.exitCode],
          { concurrency: 2 },
        );
        return exitCode === 0 ? stdout : null;
      }),
    ).pipe(
      Effect.timeoutOption(CREDENTIAL_FILL_TIMEOUT),
      Effect.map(Option.getOrNull),
      Effect.orElseSucceed(() => null),
    );

    const parsed = output === null ? null : parseGitCredentialOutput(output);
    // Only cache resolved credentials; never pin transient failures/timeouts for 60s.
    if (parsed !== null) {
      pruneExpired(nowMs);
      cache.set(key, {
        credential: parsed,
        expiresAtMs: nowMs + CREDENTIAL_TTL_MS,
      });
    }
    return parsed === null ? null : { authorization: parsed.authHeader };
  });

  const invalidate = Effect.fn("ContainerGitCredentials.invalidate")((host?: string) =>
    Effect.sync(() => {
      if (host === undefined) {
        cache.clear();
        return;
      }
      const target = `\0${host.trim().toLowerCase()}\0`;
      for (const key of cache.keys()) {
        if (key.includes(target)) cache.delete(key);
      }
    }),
  );

  return ContainerGitCredentials.of({
    resolveHeaders,
    invalidate,
  });
});

export const layer = Layer.effect(ContainerGitCredentials, make);
