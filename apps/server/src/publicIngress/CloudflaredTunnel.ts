// oxlint-disable effecttsgo/node-builtin-import -- Manages a local cloudflared process, its 127.0.0.1 metrics probe, OS process identity checks, and IP-pinned public reachability checks.
import * as NodeCrypto from "node:crypto";
import * as NodeDns from "node:dns";
import * as NodeFSP from "node:fs/promises";
import * as NodeHttp from "node:http";
import * as NodeHttps from "node:https";
import * as NodeNet from "node:net";
import * as NodePath from "node:path";

import type { FriendsError } from "@noli/contracts/friends";
import { writeFileStringAtomically } from "@noli/shared/atomicWrite";
import * as HostProcess from "@noli/shared/HostProcess";
import { makeOwnerOnly } from "@noli/shared/ownerOnlyDirectory";
import { windowsPowerShellPath } from "@noli/shared/windowsSystem";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import * as ServerConfig from "../config.ts";
import {
  ManagedToolDamagedError,
  ManagedToolMissingError,
  ManagedToolRecordError,
  ManagedToolStore,
} from "../managedTools/ManagedToolStore.ts";
import { isGloballyRoutable } from "../mcp/McpWebhookTransport.ts";
import { isProcessAlive } from "../serverRuntimeState.ts";

export const CLOUDFLARED_TOKEN_SECRET = "friends-cloudflared-token";
export const CLOUDFLARED_PID_FILENAME = "cloudflared-friends.pid.json";

const MAX_TOKEN_BYTES = 4096;
const STDERR_MAX_LINES = 64;
const STDERR_MAX_BYTES = 16 * 1024;
const READY_POLL_STARTING_MS = 1_000;
const READY_POLL_HEALTHY_MS = 15_000;
const READY_HTTP_TIMEOUT_MS = 3_000;
const QUIC_STALL_MS = 20_000;
const HEALTHY_BACKOFF_RESET_MS = 60_000;
const INITIAL_BACKOFF_MS = 1_000;
const MAX_BACKOFF_MS = 30_000;
const MAX_RAPID_METRICS_RETRIES = 5;
const ORPHAN_START_TIME_TOLERANCE_MS = 5_000;
const ORPHAN_PROBE_ATTEMPTS = 3;
const PROBE_HTTP_TIMEOUT_MS = 10_000;

const WINDOWS_PASSTHROUGH = ["SystemRoot", "WINDIR", "COMSPEC", "PATHEXT"] as const;

export type CloudflaredProtocol = "quic" | "http2";
export type CloudflaredProbeIssue =
  | "dns"
  | "origin_mismatch"
  | "edge_blocked"
  | "tls"
  | "wrong_target";

export type CloudflaredTunnelState =
  | { readonly state: "starting"; readonly protocol: CloudflaredProtocol }
  | {
      readonly state: "on";
      readonly address: string;
      readonly protocol: CloudflaredProtocol;
      readonly check: "pending" | "reachable" | "unverified";
      readonly probeIssue?: CloudflaredProbeIssue;
    }
  | { readonly state: "tool_missing" }
  | { readonly state: "tool_damaged" }
  | { readonly state: "auth_error" }
  | { readonly state: "bind_error" }
  | { readonly state: "unavailable" };

export class CloudflaredTokenError extends Schema.TaggedError<CloudflaredTokenError>()(
  "CloudflaredTokenError",
  {
    reason: Schema.Literals(["empty", "too_long", "invalid_base64", "invalid_payload"]),
  },
) {
  override get message(): string {
    return `Invalid Cloudflare Tunnel token (${this.reason}).`;
  }
}

export class CloudflaredOrphanError extends Schema.TaggedError<CloudflaredOrphanError>()(
  "CloudflaredOrphanError",
  {
    reason: Schema.Literals(["ambiguous_probe", "kill_failed"]),
    pid: Schema.Int,
  },
) {
  override get message(): string {
    return `Could not verify or stop an existing cloudflared process (${this.reason}).`;
  }
}

export class CloudflaredMetricsPortError extends Schema.TaggedError<CloudflaredMetricsPortError>()(
  "CloudflaredMetricsPortError",
  {
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    return "Could not allocate a loopback metrics port for cloudflared.";
  }
}

export class CloudflaredListenerError extends Schema.TaggedError<CloudflaredListenerError>()(
  "CloudflaredListenerError",
  {
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    return "Could not bind the local Friends ingress listener.";
  }
}

const NonEmptyString = Schema.String.check(Schema.isMinLength(1));
const CloudflaredTokenPayload = Schema.Struct({
  a: NonEmptyString,
  t: NonEmptyString,
  s: NonEmptyString,
});
const decodeTokenPayload = Schema.decodeUnknownOption(
  Schema.fromJsonString(CloudflaredTokenPayload),
);

export const CloudflaredPidRecord = Schema.Struct({
  pid: Schema.Int,
  executablePath: Schema.String,
  startedAtMs: Schema.Number,
  linuxStartTicks: Schema.optional(Schema.String),
  linuxBootId: Schema.optional(Schema.String),
});
export type CloudflaredPidRecord = typeof CloudflaredPidRecord.Type;
const decodePidRecord = Schema.decodeUnknownOption(Schema.fromJsonString(CloudflaredPidRecord));
const encodePidRecord = Schema.encodeSync(Schema.fromJsonString(CloudflaredPidRecord));

const ReadyResponse = Schema.Struct({
  readyConnections: Schema.Number,
});
const decodeReadyResponse = Schema.decodeUnknownOption(Schema.fromJsonString(ReadyResponse));

/**
 * Validates and canonicalizes a Cloudflare Tunnel token into standard padded base64 compatible
 * with cloudflared's Go `base64.StdEncoding.DecodeString`, never echoing raw token text on failure.
 */
export const parseAndCanonicalizeCloudflaredToken = (
  raw: string,
): Result.Result<string, CloudflaredTokenError> => {
  const trimmed = raw.trim();
  if (trimmed.length === 0) {
    return Result.fail(new CloudflaredTokenError({ reason: "empty" }));
  }
  if (Buffer.byteLength(trimmed, "utf8") > MAX_TOKEN_BYTES) {
    return Result.fail(new CloudflaredTokenError({ reason: "too_long" }));
  }
  if (!/^[A-Za-z0-9+/_-]+={0,2}$/.test(trimmed)) {
    return Result.fail(new CloudflaredTokenError({ reason: "invalid_base64" }));
  }
  const normalized = trimmed.replace(/-/g, "+").replace(/_/g, "/");
  const unpadded = normalized.replace(/=+$/, "");
  if (unpadded.length === 0 || unpadded.length % 4 === 1) {
    return Result.fail(new CloudflaredTokenError({ reason: "invalid_base64" }));
  }
  const padLen = (4 - (unpadded.length % 4)) % 4;
  const padded = unpadded + "=".repeat(padLen);
  const decoded = Buffer.from(padded, "base64");
  if (decoded.length === 0 || decoded.toString("base64") !== padded) {
    return Result.fail(new CloudflaredTokenError({ reason: "invalid_base64" }));
  }
  const payload = decodeTokenPayload(decoded.toString("utf8"));
  if (Option.isNone(payload)) {
    return Result.fail(new CloudflaredTokenError({ reason: "invalid_payload" }));
  }
  return Result.succeed(padded);
};

export const redactCloudflaredText = (text: string, secret?: string): string => {
  let out = text;
  if (secret && secret.length > 0) {
    out = out.split(secret).join("[REDACTED]");
    const unpadded = secret.replace(/=+$/, "");
    if (unpadded.length >= 16) out = out.split(unpadded).join("[REDACTED]");
    const urlForm = unpadded.replace(/\+/g, "-").replace(/\//g, "_");
    if (urlForm.length >= 16) out = out.split(urlForm).join("[REDACTED]");
  }
  out = out.replace(/TUNNEL_TOKEN=\S+/gi, "TUNNEL_TOKEN=[REDACTED]");
  out = out.replace(/(--token(?:=|\s+))\S+/gi, "$1[REDACTED]");
  out = out.replace(/[A-Za-z0-9+/_-]{40,}={0,2}/g, "[REDACTED]");
  return out;
};

export const makeStderrRingBuffer = (options?: {
  readonly maxLines?: number;
  readonly maxBytes?: number;
  readonly secret?: string;
}) => {
  const maxLines = options?.maxLines ?? STDERR_MAX_LINES;
  const maxBytes = options?.maxBytes ?? STDERR_MAX_BYTES;
  const secret = options?.secret;
  const lines: Array<{ readonly text: string; readonly bytes: number }> = [];
  let totalBytes = 0;
  let partial = "";

  const appendLine = (rawLine: string): string => {
    const redacted = redactCloudflaredText(rawLine, secret);
    const bytes = Buffer.byteLength(redacted, "utf8");
    const bounded =
      bytes > maxBytes ? redacted.slice(0, Math.max(0, maxBytes - 3)) + "..." : redacted;
    const boundedBytes = Buffer.byteLength(bounded, "utf8");
    lines.push({ text: bounded, bytes: boundedBytes });
    totalBytes += boundedBytes;
    while (lines.length > maxLines || totalBytes > maxBytes) {
      const removed = lines.shift();
      if (!removed) break;
      totalBytes -= removed.bytes;
    }
    return bounded;
  };

  return {
    push: (chunk: string): ReadonlyArray<string> => {
      const emitted: string[] = [];
      const parts = (partial + chunk).split(/\r?\n/);
      partial = parts.pop() ?? "";
      if (Buffer.byteLength(partial, "utf8") > maxBytes) {
        emitted.push(appendLine(partial));
        partial = "";
      }
      for (const line of parts) {
        if (line.length > 0) emitted.push(appendLine(line));
      }
      return emitted;
    },
    flush: (): ReadonlyArray<string> => {
      if (partial.length === 0) return [];
      const line = appendLine(partial);
      partial = "";
      return [line];
    },
    snapshot: (): ReadonlyArray<string> => lines.map((entry) => entry.text),
  };
};

export const classifyCloudflaredStderrLine = (
  line: string,
): "auth_error" | "metrics_bind_error" | "quic_error" | null => {
  const lower = line.toLowerCase();
  if (
    lower.includes("provided tunnel token is not valid") ||
    lower.includes("invalid tunnel token") ||
    lower.includes("failed to parse tunnel token") ||
    lower.includes("failed to decode tunnel token") ||
    lower.includes("account tag mismatch") ||
    lower.includes("tunnel not found") ||
    lower.includes("authentication failed") ||
    lower.includes("401 unauthorized") ||
    (lower.includes("unauthorized") && lower.includes("tunnel"))
  ) {
    return "auth_error";
  }
  if (
    lower.includes("failed to start metrics server") ||
    (lower.includes("metrics server") &&
      (lower.includes("address already in use") ||
        lower.includes("eaddrinuse") ||
        lower.includes("only one usage of each socket address")))
  ) {
    return "metrics_bind_error";
  }
  if (
    lower.includes("failed to dial a quic connection") ||
    lower.includes("failed to create new quic connection") ||
    lower.includes("failed to accept quic stream") ||
    lower.includes("quic: timeout") ||
    lower.includes("no recent network activity") ||
    (lower.includes("udp") && lower.includes("operation not permitted"))
  ) {
    return "quic_error";
  }
  return null;
};

/** Linux `/proc/<pid>/stat` field 22 (`starttime` ticks), anchored after the last `)` in `comm`. */
export const parseLinuxProcStatStartTicks = (statContent: string): string | null => {
  const closeParen = statContent.lastIndexOf(")");
  if (closeParen < 0) return null;
  const fields = statContent
    .slice(closeParen + 1)
    .trim()
    .split(/\s+/);
  const startTicks = fields[19];
  return startTicks !== undefined && /^\d+$/.test(startTicks) ? startTicks : null;
};

/** Parses `ps -p <pid> -ww -o lstart=,command=` run under `LC_ALL=C` and `TZ=UTC`. */
export const parseMacPsOutput = (
  output: string,
): { readonly startedAtMs: number; readonly command: string } | null => {
  const line = output
    .split(/\r?\n/)
    .map((entry) => entry.trim())
    .find((entry) => entry.length > 0);
  if (!line) return null;
  const match =
    /^([A-Z][a-z]{2}\s+[A-Z][a-z]{2}\s+\d{1,2}\s+\d{2}:\d{2}:\d{2}\s+\d{4})\s+(.+)$/.exec(line);
  if (!match) return null;
  const startedAtMs = Date.parse(`${match[1]} UTC`);
  if (!Number.isFinite(startedAtMs)) return null;
  return { startedAtMs, command: match[2]!.trim() };
};

export const parseWindowsProcessOutput = (
  output: string,
):
  | { readonly _tag: "Gone" }
  | { readonly _tag: "Present"; readonly startedAtMs: number; readonly executablePath: string }
  | null => {
  const line = output
    .split(/\r?\n/)
    .map((entry) => entry.trim())
    .find((entry) => entry.length > 0);
  if (!line) return null;
  if (line === "GONE") return { _tag: "Gone" };
  const tab = line.indexOf("\t");
  if (tab < 0) return null;
  const startedAtMs = Number(line.slice(0, tab));
  if (!Number.isFinite(startedAtMs)) return null;
  return { _tag: "Present", startedAtMs, executablePath: line.slice(tab + 1).trim() };
};

export type OrphanInspectVerdict =
  | { readonly _tag: "Gone" }
  | { readonly _tag: "Match" }
  | { readonly _tag: "Ambiguous"; readonly detail: string };

export const buildCloudflaredSpawnSpec = (input: {
  readonly executablePath: string;
  readonly runtimeDir: string;
  readonly emptyConfigPath: string;
  readonly metricsPort: number;
  readonly protocol: CloudflaredProtocol;
  readonly canonicalToken: string;
  readonly platform: NodeJS.Platform;
  readonly hostEnv: NodeJS.ProcessEnv;
}) => {
  const env: Record<string, string> = {
    HOME: input.runtimeDir,
    USERPROFILE: input.runtimeDir,
    XDG_CONFIG_HOME: input.runtimeDir,
    XDG_CACHE_HOME: input.runtimeDir,
    XDG_DATA_HOME: input.runtimeDir,
    TEMP: input.runtimeDir,
    TMP: input.runtimeDir,
    TUNNEL_TOKEN: input.canonicalToken,
    NO_AUTOUPDATE: "true",
    ...(input.protocol === "quic" ? { TUNNEL_POST_QUANTUM: "true" } : {}),
  };
  if (input.platform === "win32") {
    for (const key of WINDOWS_PASSTHROUGH) {
      const value = input.hostEnv[key];
      if (value !== undefined) env[key] = value;
    }
    env.APPDATA = input.runtimeDir;
    env.LOCALAPPDATA = input.runtimeDir;
  }
  return {
    executablePath: input.executablePath,
    args: [
      "tunnel",
      "--no-autoupdate",
      "--config",
      input.emptyConfigPath,
      "--metrics",
      `127.0.0.1:${input.metricsPort}`,
      "--protocol",
      input.protocol,
      "run",
    ] as const,
    env,
  };
};

const timingSafeEqualUtf8 = (left: string, right: string): boolean => {
  const a = Buffer.from(left, "utf8");
  const b = Buffer.from(right, "utf8");
  return a.length === b.length && NodeCrypto.timingSafeEqual(a, b);
};

export const classifyProbeResponse = (
  statusCode: number | undefined,
  headers: NodeHttp.IncomingHttpHeaders,
  expectedNonce: string,
): { readonly check: "reachable" | "unverified"; readonly probeIssue?: CloudflaredProbeIssue } => {
  const rawEcho = headers["x-noli-friends-probe"];
  const echo = typeof rawEcho === "string" ? rawEcho.trim() : "";
  if (statusCode === 200 && echo.length > 0 && timingSafeEqualUtf8(echo, expectedNonce)) {
    return { check: "reachable" };
  }
  if (
    statusCode !== undefined &&
    (statusCode === 502 ||
      statusCode === 503 ||
      statusCode === 504 ||
      (statusCode >= 520 && statusCode <= 530))
  ) {
    return { check: "unverified", probeIssue: "origin_mismatch" };
  }
  if (
    statusCode !== undefined &&
    (statusCode === 301 ||
      statusCode === 302 ||
      statusCode === 303 ||
      statusCode === 307 ||
      statusCode === 308 ||
      statusCode === 401 ||
      statusCode === 403)
  ) {
    return { check: "unverified", probeIssue: "edge_blocked" };
  }
  return { check: "unverified", probeIssue: "wrong_target" };
};

export const classifyProbeError = (error: unknown): CloudflaredProbeIssue => {
  const code =
    typeof error === "object" && error !== null && "code" in error && typeof error.code === "string"
      ? error.code
      : "";
  if (
    code.startsWith("CERT_") ||
    code.startsWith("ERR_TLS_") ||
    code.startsWith("SSL_") ||
    code === "UNABLE_TO_VERIFY_LEAF_SIGNATURE" ||
    code === "DEPTH_ZERO_SELF_SIGNED_CERT" ||
    code === "SELF_SIGNED_CERT_IN_CHAIN" ||
    code === "HOSTNAME_MISMATCH"
  ) {
    return "tls";
  }
  return "edge_blocked";
};

export const probePublicIngress = Effect.fn("CloudflaredTunnel.probePublicIngress")(
  function* (input: { readonly hostname: string; readonly nonce: string }) {
    const dnsResult = yield* Effect.tryPromise({
      try: () => NodeDns.promises.lookup(input.hostname, { all: true }),
      catch: () => "dns" as const,
    }).pipe(Effect.result);
    if (Result.isFailure(dnsResult)) {
      return { check: "unverified" as const, probeIssue: "dns" as const };
    }
    const ips = dnsResult.success;
    if (ips.length === 0 || !ips.every((entry) => isGloballyRoutable(entry.address))) {
      return { check: "unverified" as const, probeIssue: "dns" as const };
    }
    const responseResult = yield* Effect.tryPromise({
      try: async (signal) => {
        const { promise, resolve, reject } = Promise.withResolvers<{
          readonly statusCode: number | undefined;
          readonly headers: NodeHttp.IncomingHttpHeaders;
        }>();
        const req = NodeHttps.request(
          {
            hostname: input.hostname,
            path: `/join?probe=${encodeURIComponent(input.nonce)}`,
            method: "GET",
            agent: false,
            signal,
            headers: {
              "accept-encoding": "identity",
              "noli-friend-mesh": "1",
            },
            lookup: (_name, options, cb) =>
              options.all ? cb(null, ips) : cb(null, ips[0]!.address, ips[0]!.family),
          },
          (res) => {
            res.resume();
            resolve({ statusCode: res.statusCode, headers: res.headers });
          },
        );
        req.once("error", reject);
        req.setTimeout(PROBE_HTTP_TIMEOUT_MS, () => {
          req.destroy(new Error("probe timeout"));
        });
        req.end();
        return await promise;
      },
      catch: (error) => classifyProbeError(error),
    }).pipe(Effect.result);
    if (Result.isFailure(responseResult)) {
      return { check: "unverified" as const, probeIssue: responseResult.failure };
    }
    return classifyProbeResponse(
      responseResult.success.statusCode,
      responseResult.success.headers,
      input.nonce,
    );
  },
);

const reserveEphemeralLoopbackPort = Effect.callback<number, CloudflaredMetricsPortError>(
  (resume) => {
    const probe = NodeNet.createServer();
    probe.once("error", (cause) => resume(Effect.fail(new CloudflaredMetricsPortError({ cause }))));
    probe.listen(0, "127.0.0.1", () => {
      const address = probe.address();
      const port = typeof address === "object" && address !== null ? address.port : 0;
      probe.close(() => {
        if (port > 0) resume(Effect.succeed(port));
        else resume(Effect.fail(new CloudflaredMetricsPortError({})));
      });
    });
  },
);

const checkLocalReadyEndpoint = (metricsPort: number, childPid: number) =>
  Effect.tryPromise({
    try: async (signal) => {
      if (!isProcessAlive(childPid)) return false;
      const { promise, resolve, reject } = Promise.withResolvers<boolean>();
      const req = NodeHttp.request(
        {
          hostname: "127.0.0.1",
          port: metricsPort,
          path: "/ready",
          method: "GET",
          agent: false,
          signal,
        },
        (res) => {
          const chunks: Buffer[] = [];
          let bytes = 0;
          res.on("data", (chunk: Buffer) => {
            bytes += chunk.length;
            if (bytes <= 16_384) chunks.push(chunk);
          });
          res.once("end", () => {
            if (res.statusCode !== 200 || !isProcessAlive(childPid)) {
              resolve(false);
              return;
            }
            const parsed = decodeReadyResponse(Buffer.concat(chunks).toString("utf8"));
            resolve(Option.isSome(parsed) && parsed.value.readyConnections >= 1);
          });
          res.once("error", () => resolve(false));
        },
      );
      req.once("error", reject);
      req.setTimeout(READY_HTTP_TIMEOUT_MS, () => req.destroy(new Error("ready timeout")));
      req.end();
      return await promise;
    },
    catch: () => false,
  }).pipe(Effect.orElseSucceed(() => false));

const errnoCode = (error: unknown): string | undefined =>
  typeof error === "object" && error !== null && "code" in error && typeof error.code === "string"
    ? error.code
    : undefined;

const captureLinuxProcessIdentity = (pid: number) =>
  Effect.tryPromise({
    try: async () => {
      const [statContent, bootId] = await Promise.all([
        NodeFSP.readFile(`/proc/${pid}/stat`, "utf8"),
        NodeFSP.readFile("/proc/sys/kernel/random/boot_id", "utf8"),
      ]);
      const linuxStartTicks = parseLinuxProcStatStartTicks(statContent);
      return {
        ...(linuxStartTicks ? { linuxStartTicks } : {}),
        linuxBootId: bootId.trim(),
      };
    },
    catch: () => ({}),
  }).pipe(Effect.orElseSucceed(() => ({})));

export interface CloudflaredOrphanInspector {
  readonly isAlive: (pid: number) => boolean;
  readonly inspect: (record: CloudflaredPidRecord) => Effect.Effect<OrphanInspectVerdict>;
  readonly signal: (pid: number, sig: NodeJS.Signals) => void;
}

const makeDefaultOrphanInspector = (
  platform: NodeJS.Platform,
  hostEnv: NodeJS.ProcessEnv,
  spawner: ChildProcessSpawner.ChildProcessSpawner["Service"],
): CloudflaredOrphanInspector => {
  const inspectLinux = (record: CloudflaredPidRecord): Effect.Effect<OrphanInspectVerdict> =>
    Effect.tryPromise({
      try: async (): Promise<OrphanInspectVerdict> => {
        let procStat: Awaited<ReturnType<typeof NodeFSP.stat>>;
        try {
          procStat = await NodeFSP.stat(`/proc/${record.pid}`);
        } catch (error) {
          const code = errnoCode(error);
          if (code === "ENOENT" || code === "ESRCH") return { _tag: "Gone" };
          return { _tag: "Ambiguous", detail: `proc stat failed (${code ?? "unknown"})` };
        }
        if (process.getuid !== undefined && procStat.uid !== process.getuid()) {
          return { _tag: "Gone" };
        }
        try {
          const [exeLink, statContent, bootId] = await Promise.all([
            NodeFSP.readlink(`/proc/${record.pid}/exe`),
            NodeFSP.readFile(`/proc/${record.pid}/stat`, "utf8"),
            NodeFSP.readFile("/proc/sys/kernel/random/boot_id", "utf8"),
          ]);
          const exePath = exeLink.endsWith(" (deleted)")
            ? exeLink.slice(0, -" (deleted)".length)
            : exeLink;
          if (exePath !== record.executablePath) return { _tag: "Gone" };
          if (record.linuxBootId !== undefined && bootId.trim() !== record.linuxBootId) {
            return { _tag: "Gone" };
          }
          const ticks = parseLinuxProcStatStartTicks(statContent);
          if (ticks === null) {
            return { _tag: "Ambiguous", detail: "unreadable /proc/<pid>/stat" };
          }
          if (record.linuxStartTicks !== undefined) {
            return ticks === record.linuxStartTicks ? { _tag: "Match" } : { _tag: "Gone" };
          }
          return Math.abs(procStat.ctimeMs - record.startedAtMs) <= ORPHAN_START_TIME_TOLERANCE_MS
            ? { _tag: "Match" }
            : { _tag: "Gone" };
        } catch (error) {
          const code = errnoCode(error);
          if (code === "ENOENT" || code === "ESRCH") return { _tag: "Gone" };
          // Same uid with EACCES/EPERM or transient I/O error stays ambiguous, never assumed gone.
          return { _tag: "Ambiguous", detail: `proc inspection failed (${code ?? "unknown"})` };
        }
      },
      catch: () => ({ _tag: "Ambiguous", detail: "linux proc inspection failed" }) as const,
    }).pipe(Effect.catch((verdict) => Effect.succeed(verdict)));

  const inspectDarwin = (record: CloudflaredPidRecord): Effect.Effect<OrphanInspectVerdict> =>
    Effect.scoped(
      Effect.gen(function* () {
        const child = yield* spawner.spawn(
          ChildProcess.make("ps", ["-p", String(record.pid), "-ww", "-o", "lstart=,command="], {
            env: { LC_ALL: "C", TZ: "UTC" },
            extendEnv: false,
            stdin: "ignore",
            stderr: "ignore",
            forceKillAfter: "1 second",
          }),
        );
        const [stdout, exitCode] = yield* Effect.all(
          [child.stdout.pipe(Stream.decodeText(), Stream.mkString), child.exitCode],
          { concurrency: "unbounded" },
        );
        if (Number(exitCode) !== 0 || stdout.trim().length === 0) {
          return isProcessAlive(record.pid)
            ? ({ _tag: "Ambiguous", detail: "ps returned no process info" } as const)
            : ({ _tag: "Gone" } as const);
        }
        const parsed = parseMacPsOutput(stdout);
        if (parsed === null) {
          return { _tag: "Ambiguous", detail: "could not parse ps output" } as const;
        }
        const matchesExecutable =
          parsed.command === record.executablePath ||
          parsed.command.startsWith(`${record.executablePath} `);
        const matchesTime =
          Math.abs(parsed.startedAtMs - record.startedAtMs) <= ORPHAN_START_TIME_TOLERANCE_MS;
        return matchesExecutable && matchesTime
          ? ({ _tag: "Match" } as const)
          : ({ _tag: "Gone" } as const);
      }),
    ).pipe(
      Effect.timeoutOrElse({
        duration: "5 seconds",
        orElse: () => Effect.succeed({ _tag: "Ambiguous", detail: "ps timed out" } as const),
      }),
      Effect.orElseSucceed(() =>
        isProcessAlive(record.pid)
          ? ({ _tag: "Ambiguous", detail: "ps failed" } as const)
          : ({ _tag: "Gone" } as const),
      ),
    );

  const inspectWindows = (record: CloudflaredPidRecord): Effect.Effect<OrphanInspectVerdict> =>
    Effect.scoped(
      Effect.gen(function* () {
        const script = [
          `$p = Get-CimInstance Win32_Process -Filter "ProcessId=${record.pid}" -ErrorAction SilentlyContinue`,
          `if ($null -eq $p) { [Console]::WriteLine("GONE") } else {`,
          `  $ms = if ($p.CreationDate) { ([DateTimeOffset]$p.CreationDate).ToUnixTimeMilliseconds().ToString() } else { "NaN" }`,
          `  $exe = if ($p.ExecutablePath) { $p.ExecutablePath } else { "" }`,
          `  [Console]::WriteLine($ms + [char]9 + $exe)`,
          `}`,
        ].join("\n");
        const child = yield* spawner.spawn(
          ChildProcess.make(
            windowsPowerShellPath(hostEnv),
            ["-NoProfile", "-NonInteractive", "-Command", script],
            {
              stdin: "ignore",
              stderr: "ignore",
              forceKillAfter: "2 seconds",
            },
          ),
        );
        const [stdout, exitCode] = yield* Effect.all(
          [child.stdout.pipe(Stream.decodeText(), Stream.mkString), child.exitCode],
          { concurrency: "unbounded" },
        );
        if (Number(exitCode) !== 0 || stdout.trim().length === 0) {
          return isProcessAlive(record.pid)
            ? ({ _tag: "Ambiguous", detail: "PowerShell process query failed" } as const)
            : ({ _tag: "Gone" } as const);
        }
        const parsed = parseWindowsProcessOutput(stdout);
        if (parsed === null) {
          return { _tag: "Ambiguous", detail: "unparseable PowerShell output" } as const;
        }
        if (parsed._tag === "Gone") return { _tag: "Gone" } as const;
        if (Math.abs(parsed.startedAtMs - record.startedAtMs) > ORPHAN_START_TIME_TOLERANCE_MS) {
          return { _tag: "Gone" } as const;
        }
        if (parsed.executablePath.length === 0) {
          return { _tag: "Ambiguous", detail: "missing executable path" } as const;
        }
        return parsed.executablePath.toLowerCase() === record.executablePath.toLowerCase()
          ? ({ _tag: "Match" } as const)
          : ({ _tag: "Gone" } as const);
      }),
    ).pipe(
      Effect.timeoutOrElse({
        duration: "10 seconds",
        orElse: () =>
          Effect.succeed({ _tag: "Ambiguous", detail: "PowerShell query timed out" } as const),
      }),
      Effect.orElseSucceed(() =>
        isProcessAlive(record.pid)
          ? ({ _tag: "Ambiguous", detail: "PowerShell failed" } as const)
          : ({ _tag: "Gone" } as const),
      ),
    );

  return {
    isAlive: isProcessAlive,
    inspect: (record) => {
      if (!Number.isSafeInteger(record.pid) || record.pid <= 0 || !isProcessAlive(record.pid)) {
        return Effect.succeed({ _tag: "Gone" });
      }
      if (platform === "linux") return inspectLinux(record);
      if (platform === "darwin") return inspectDarwin(record);
      if (platform === "win32") return inspectWindows(record);
      return Effect.succeed({ _tag: "Ambiguous", detail: `unsupported platform ${platform}` });
    },
    signal: (pid, sig) => {
      try {
        process.kill(pid, sig);
      } catch {
        // Ignore ESRCH when process exited between liveness check and signal.
      }
    },
  };
};

export interface CloudflaredListenerHandle {
  readonly port?: number;
  readonly count: () => number;
  readonly disconnect: () => void;
}

export interface CloudflaredRunInput {
  readonly hostname: string;
  readonly loopbackPort: number;
  readonly canonicalToken: string;
  readonly bindListener: (input: {
    readonly port: number;
    readonly expectedHostname: string;
    readonly getProbeNonce: () => string | null;
    readonly onListenerError: (error: Error) => void;
  }) => Effect.Effect<
    CloudflaredListenerHandle,
    FriendsError | CloudflaredListenerError,
    Scope.Scope
  >;
  readonly onListener?: (listener: CloudflaredListenerHandle | undefined) => void;
  readonly onStatus: (status: CloudflaredTunnelState) => Effect.Effect<void>;
  readonly onReady: (hostname: string) => Effect.Effect<void>;
  readonly probe?: (input: { readonly hostname: string; readonly nonce: string }) => Effect.Effect<{
    readonly check: "reachable" | "unverified";
    readonly probeIssue?: CloudflaredProbeIssue;
  }>;
  readonly checkReady?: (metricsPort: number, childPid: number) => Effect.Effect<boolean>;
  readonly reserveMetricsPort?: Effect.Effect<number, CloudflaredMetricsPortError>;
  readonly timing?: {
    readonly readyPollStartingMs?: number;
    readonly readyPollHealthyMs?: number;
    readonly quicStallMs?: number;
    readonly postReadyRestartMs?: number;
    readonly healthyBackoffResetMs?: number;
    readonly initialBackoffMs?: number;
    readonly maxBackoffMs?: number;
    readonly orphanGracefulWaitMs?: number;
    readonly orphanForceWaitMs?: number;
  };
}

export interface CloudflaredTunnelOptions {
  readonly orphanInspector?: CloudflaredOrphanInspector;
  readonly probeTimeoutMs?: number;
}

const isToolMissingError = Schema.is(ManagedToolMissingError);
const isToolDamagedError = Schema.is(ManagedToolDamagedError);
const isToolRecordError = Schema.is(ManagedToolRecordError);

const classifyLeaseError = (error: unknown): "tool_missing" | "tool_damaged" | "unavailable" => {
  if (isToolMissingError(error)) return "tool_missing";
  if (isToolDamagedError(error) || isToolRecordError(error)) {
    return "tool_damaged";
  }
  return "unavailable";
};

export const make = Effect.fn("CloudflaredTunnel.make")(function* (
  options?: CloudflaredTunnelOptions,
) {
  const config = yield* ServerConfig.ServerConfig;
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const toolStore = yield* ManagedToolStore;
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const platform = yield* HostProcess.Platform;
  const hostEnv = yield* HostProcess.Environment;
  const runtimeServices = yield* Effect.context<FileSystem.FileSystem | Path.Path>();

  const pidFilePath = path.join(config.stateDir, CLOUDFLARED_PID_FILENAME);
  const orphanInspector =
    options?.orphanInspector ?? makeDefaultOrphanInspector(platform, hostEnv, spawner);

  const removePidFile = fs.remove(pidFilePath, { force: true }).pipe(Effect.ignore);

  const waitForExit = Effect.fn("CloudflaredTunnel.waitForExit")(function* (
    pid: number,
    maxMs: number,
  ) {
    const deadline = (yield* Clock.currentTimeMillis) + maxMs;
    while (orphanInspector.isAlive(pid)) {
      if ((yield* Clock.currentTimeMillis) >= deadline) return false;
      yield* Effect.sleep("100 millis");
    }
    return true;
  });

  const probeOrphan = Effect.fn("CloudflaredTunnel.probeOrphan")(function* (
    record: CloudflaredPidRecord,
  ) {
    let verdict: OrphanInspectVerdict = { _tag: "Ambiguous", detail: "uninitialized" };
    for (let attempt = 0; attempt < ORPHAN_PROBE_ATTEMPTS; attempt++) {
      verdict = yield* orphanInspector.inspect(record);
      if (verdict._tag !== "Ambiguous") break;
      if (attempt < ORPHAN_PROBE_ATTEMPTS - 1) {
        yield* Effect.sleep((attempt + 1) * 250);
      }
    }
    return verdict;
  });

  const reapOrphanOnStartup = Effect.fn("CloudflaredTunnel.reapOrphanOnStartup")(function* (
    gracefulWaitMs = 5_000,
    forceWaitMs = 2_000,
  ) {
    const raw = yield* fs.readFileString(pidFilePath).pipe(
      Effect.asSome,
      Effect.catchIf(
        (error) => error.reason._tag === "NotFound",
        () => Effect.succeed(Option.none<string>()),
      ),
      Effect.orElseSucceed(() => Option.none<string>()),
    );
    if (Option.isNone(raw)) return;
    const decoded = decodePidRecord(raw.value);
    if (Option.isNone(decoded)) {
      yield* removePidFile;
      return;
    }
    const record = decoded.value;
    if (!Number.isSafeInteger(record.pid) || record.pid <= 0) {
      yield* removePidFile;
      return;
    }

    const verdict = yield* probeOrphan(record);
    if (verdict._tag === "Gone") {
      yield* removePidFile;
      return;
    }
    if (verdict._tag === "Ambiguous") {
      yield* Effect.logWarning("Ambiguous cloudflared PID record left in place", {
        pid: record.pid,
        detail: verdict.detail,
      });
      return yield* new CloudflaredOrphanError({
        reason: "ambiguous_probe",
        pid: record.pid,
      });
    }

    orphanInspector.signal(record.pid, "SIGTERM");
    const stoppedGracefully = yield* waitForExit(record.pid, gracefulWaitMs);
    if (!stoppedGracefully) {
      // Re-verify process identity before escalating to SIGKILL in case the original child
      // exited and the OS reused its PID during the graceful wait window.
      const beforeKill = yield* probeOrphan(record);
      if (beforeKill._tag === "Gone") {
        yield* removePidFile;
        return;
      }
      if (beforeKill._tag === "Ambiguous") {
        yield* Effect.logWarning("Ambiguous cloudflared PID before SIGKILL; leaving record", {
          pid: record.pid,
          detail: beforeKill.detail,
        });
        return yield* new CloudflaredOrphanError({
          reason: "ambiguous_probe",
          pid: record.pid,
        });
      }
      orphanInspector.signal(record.pid, "SIGKILL");
      const stoppedForced = yield* waitForExit(record.pid, forceWaitMs);
      if (!stoppedForced) {
        const afterKill = yield* probeOrphan(record);
        if (afterKill._tag === "Gone") {
          yield* removePidFile;
          return;
        }
        return yield* new CloudflaredOrphanError({
          reason: afterKill._tag === "Ambiguous" ? "ambiguous_probe" : "kill_failed",
          pid: record.pid,
        });
      }
    }
    yield* removePidFile;
  });

  const clearOrphanRecord = Effect.fn("CloudflaredTunnel.clearOrphanRecord")(function* () {
    yield* removePidFile;
  });

  type AttemptOutcome =
    | {
        readonly _tag: "Fatal";
        readonly state: "tool_missing" | "tool_damaged" | "auth_error" | "bind_error";
      }
    | { readonly _tag: "RetryMetricsPort" }
    | { readonly _tag: "FailoverHttp2" }
    | { readonly _tag: "RetryBackoff"; readonly resetBackoff: boolean };

  const run = Effect.fn("CloudflaredTunnel.run")(function* (input: CloudflaredRunInput) {
    const timing = {
      readyPollStartingMs: input.timing?.readyPollStartingMs ?? READY_POLL_STARTING_MS,
      readyPollHealthyMs: input.timing?.readyPollHealthyMs ?? READY_POLL_HEALTHY_MS,
      quicStallMs: input.timing?.quicStallMs ?? QUIC_STALL_MS,
      postReadyRestartMs: input.timing?.postReadyRestartMs ?? 45_000,
      healthyBackoffResetMs: input.timing?.healthyBackoffResetMs ?? HEALTHY_BACKOFF_RESET_MS,
      initialBackoffMs: input.timing?.initialBackoffMs ?? INITIAL_BACKOFF_MS,
      maxBackoffMs: input.timing?.maxBackoffMs ?? MAX_BACKOFF_MS,
    };
    const checkReady = input.checkReady ?? checkLocalReadyEndpoint;
    const probe = input.probe ?? probePublicIngress;
    const reservePort = input.reserveMetricsPort ?? reserveEphemeralLoopbackPort;

    const orphanResult = yield* reapOrphanOnStartup(
      input.timing?.orphanGracefulWaitMs,
      input.timing?.orphanForceWaitMs,
    ).pipe(Effect.result);
    if (Result.isFailure(orphanResult)) {
      yield* input.onStatus({ state: "bind_error" });
      return;
    }

    let protocol: CloudflaredProtocol = "quic";
    let backoffMs = timing.initialBackoffMs;
    let rapidMetricsRetries = 0;

    for (;;) {
      yield* input.onStatus({ state: "starting", protocol });
      const outcome = yield* runAttempt({
        input,
        protocol,
        timing,
        checkReady,
        probe,
        reservePort,
      });

      if (outcome._tag === "Fatal") {
        yield* input.onStatus({ state: outcome.state });
        return;
      }
      if (outcome._tag === "RetryMetricsPort") {
        rapidMetricsRetries += 1;
        if (rapidMetricsRetries <= MAX_RAPID_METRICS_RETRIES) {
          continue;
        }
        rapidMetricsRetries = 0;
        yield* input.onStatus({ state: "unavailable" });
        yield* Effect.sleep(backoffMs);
        backoffMs = Math.min(backoffMs * 2, timing.maxBackoffMs);
        continue;
      }
      rapidMetricsRetries = 0;
      if (outcome._tag === "FailoverHttp2") {
        protocol = "http2";
        continue;
      }
      if (outcome.resetBackoff) {
        backoffMs = timing.initialBackoffMs;
      }
      yield* input.onStatus({ state: "unavailable" });
      yield* Effect.sleep(backoffMs);
      backoffMs = Math.min(backoffMs * 2, timing.maxBackoffMs);
    }
  });

  const runAttempt = (args: {
    readonly input: CloudflaredRunInput;
    readonly protocol: CloudflaredProtocol;
    readonly timing: {
      readonly readyPollStartingMs: number;
      readonly readyPollHealthyMs: number;
      readonly quicStallMs: number;
      readonly postReadyRestartMs: number;
      readonly healthyBackoffResetMs: number;
    };
    readonly checkReady: (metricsPort: number, childPid: number) => Effect.Effect<boolean>;
    readonly probe: (input: {
      readonly hostname: string;
      readonly nonce: string;
    }) => Effect.Effect<{
      readonly check: "reachable" | "unverified";
      readonly probeIssue?: CloudflaredProbeIssue;
    }>;
    readonly reservePort: Effect.Effect<number, CloudflaredMetricsPortError>;
  }): Effect.Effect<AttemptOutcome> =>
    // Outer Scope (released 3rd): ManagedToolStore.lease("cloudflared")
    Effect.scoped(
      Effect.gen(function* () {
        const leased = yield* toolStore.lease("cloudflared").pipe(Effect.result);
        if (Result.isFailure(leased)) {
          const mapped = classifyLeaseError(leased.failure);
          return mapped === "unavailable"
            ? ({ _tag: "RetryBackoff", resetBackoff: false } as const)
            : ({ _tag: "Fatal", state: mapped } as const);
        }
        const lease = leased.success;
        let activeProbeNonce: string | null = null;

        // Middle Scope (released 2nd, after child exit): bindLoopback(127.0.0.1:<port>)
        return yield* Effect.scoped(
          Effect.gen(function* () {
            const listenerFailed = yield* Deferred.make<Error>();
            const bound = yield* args.input
              .bindListener({
                port: args.input.loopbackPort,
                expectedHostname: args.input.hostname,
                getProbeNonce: () => activeProbeNonce,
                onListenerError: (error) => {
                  Deferred.doneUnsafe(listenerFailed, Effect.succeed(error));
                },
              })
              .pipe(Effect.result);
            if (Result.isFailure(bound)) {
              return { _tag: "Fatal", state: "bind_error" } as const;
            }
            const listener = bound.success;
            args.input.onListener?.(listener);
            yield* Effect.addFinalizer(() =>
              Effect.sync(() => {
                args.input.onListener?.(undefined);
              }),
            );

            const metricsPortResult = yield* args.reservePort.pipe(Effect.result);
            if (Result.isFailure(metricsPortResult)) {
              return { _tag: "RetryMetricsPort" } as const;
            }
            const metricsPort = metricsPortResult.success;

            // Inner Scope (released 1st, before unbind and before lease release): cloudflared child + pid.json
            return yield* Effect.scoped(
              Effect.gen(function* () {
                const runtimeDir = NodePath.join(
                  config.stateDir,
                  `cloudflared-runtime-${NodeCrypto.randomUUID()}`,
                );
                const emptyConfigPath = NodePath.join(runtimeDir, "config.json");
                let spawnedPid: number | null = null;

                // Registered before spawning so LIFO finalization runs this AFTER child exit.
                yield* Effect.addFinalizer(() =>
                  Effect.gen(function* () {
                    if (spawnedPid === null || !orphanInspector.isAlive(spawnedPid)) {
                      yield* removePidFile;
                    }
                    yield* fs
                      .remove(runtimeDir, { recursive: true, force: true })
                      .pipe(Effect.ignore);
                  }),
                );

                const prepResult = yield* Effect.gen(function* () {
                  yield* fs.makeDirectory(runtimeDir, { recursive: true, mode: 0o700 });
                  yield* makeOwnerOnly(runtimeDir);
                  yield* fs.writeFileString(emptyConfigPath, "{}\n", { mode: 0o600 });
                }).pipe(Effect.provide(runtimeServices), Effect.result);
                if (Result.isFailure(prepResult)) {
                  return { _tag: "RetryBackoff", resetBackoff: false } as const;
                }

                const resolvedExecutablePath = yield* fs
                  .realPath(lease.executablePath)
                  .pipe(Effect.orElseSucceed(() => lease.executablePath));
                const spawnSpec = buildCloudflaredSpawnSpec({
                  executablePath: resolvedExecutablePath,
                  runtimeDir,
                  emptyConfigPath,
                  metricsPort,
                  protocol: args.protocol,
                  canonicalToken: args.input.canonicalToken,
                  platform,
                  hostEnv,
                });

                // Spawn and persist pid.json atomically without interruption tearing them apart.
                const spawned = yield* Effect.uninterruptible(
                  Effect.gen(function* () {
                    const child = yield* spawner.spawn(
                      ChildProcess.make(spawnSpec.executablePath, [...spawnSpec.args], {
                        cwd: runtimeDir,
                        env: spawnSpec.env,
                        extendEnv: false,
                        detached: false,
                        shell: false,
                        stdin: "ignore",
                        stdout: "ignore",
                        stderr: "pipe",
                        forceKillAfter: "5 seconds",
                      }),
                    );
                    const pid = Number(child.pid);
                    spawnedPid = pid;
                    const startedAtMs = yield* Clock.currentTimeMillis;
                    const linuxIdentity =
                      platform === "linux" ? yield* captureLinuxProcessIdentity(pid) : {};
                    const record: CloudflaredPidRecord = {
                      pid,
                      executablePath: resolvedExecutablePath,
                      startedAtMs,
                      ...linuxIdentity,
                    };
                    yield* writeFileStringAtomically({
                      filePath: pidFilePath,
                      contents: `${encodePidRecord(record)}\n`,
                    }).pipe(Effect.provide(runtimeServices));
                    if (platform !== "win32") {
                      yield* fs.chmod(pidFilePath, 0o600).pipe(Effect.ignore);
                    }
                    return child;
                  }),
                ).pipe(Effect.result);

                if (Result.isFailure(spawned)) {
                  return { _tag: "RetryBackoff", resetBackoff: false } as const;
                }
                const child = spawned.success;
                const childPid = Number(child.pid);

                const stderrBuffer = makeStderrRingBuffer({ secret: args.input.canonicalToken });
                let sawAuthError = false;
                let sawMetricsBindError = false;
                let sawQuicError = false;
                const abortOutcome = yield* Deferred.make<AttemptOutcome>();

                const stderrFiber = yield* child.stderr.pipe(
                  Stream.decodeText(),
                  Stream.runForEach((chunk) =>
                    Effect.gen(function* () {
                      const lines = stderrBuffer.push(chunk);
                      for (const line of lines) {
                        const kind = classifyCloudflaredStderrLine(line);
                        if (kind === "auth_error") {
                          sawAuthError = true;
                          yield* Deferred.succeed(abortOutcome, {
                            _tag: "Fatal",
                            state: "auth_error",
                          });
                        } else if (kind === "metrics_bind_error") {
                          sawMetricsBindError = true;
                          yield* Deferred.succeed(abortOutcome, { _tag: "RetryMetricsPort" });
                        } else if (kind === "quic_error") {
                          sawQuicError = true;
                        }
                      }
                    }),
                  ),
                  Effect.ignore,
                  Effect.forkScoped,
                );

                let becameReady = false;
                let degraded = false;
                let probeGen = 0;
                let degradedSinceMs: number | null = null;
                let consecutiveUnready = 0;
                let degradedPollMs = args.timing.readyPollStartingMs;
                let healthySinceMs: number | null = null;
                const attemptStartMs = yield* Clock.currentTimeMillis;
                const maxDegradedPollMs = Math.max(
                  args.timing.readyPollStartingMs * 8,
                  Math.min(args.timing.readyPollHealthyMs, 10_000),
                );

                const launchProbe = Effect.fn("CloudflaredTunnel.launchProbe")(
                  function* (myProbeGen: number) {
                    const nonce = NodeCrypto.randomBytes(16).toString("hex");
                    activeProbeNonce = nonce;
                    const result = yield* args.probe({ hostname: args.input.hostname, nonce }).pipe(
                      Effect.ensuring(
                        Effect.sync(() => {
                          if (activeProbeNonce === nonce) activeProbeNonce = null;
                        }),
                      ),
                    );
                    if (degraded || myProbeGen !== probeGen) return;
                    yield* args.input.onStatus({
                      state: "on",
                      address: args.input.hostname,
                      protocol: args.protocol,
                      check: result.check,
                      ...(result.probeIssue ? { probeIssue: result.probeIssue } : {}),
                    });
                  },
                  (effect) => Effect.ignore(effect),
                );

                yield* Effect.gen(function* () {
                  for (;;) {
                    const ready = yield* args.checkReady(metricsPort, childPid);
                    const now = yield* Clock.currentTimeMillis;
                    if (ready) {
                      consecutiveUnready = 0;
                      degradedSinceMs = null;
                      degradedPollMs = args.timing.readyPollStartingMs;
                      if (healthySinceMs === null) {
                        healthySinceMs = now;
                      }
                      if (!becameReady || degraded) {
                        const firstReady = !becameReady;
                        becameReady = true;
                        degraded = false;
                        const myProbeGen = ++probeGen;
                        if (firstReady) {
                          yield* args.input.onReady(args.input.hostname);
                        }
                        yield* args.input.onStatus({
                          state: "on",
                          address: args.input.hostname,
                          protocol: args.protocol,
                          check: "pending",
                        });
                        yield* Effect.forkScoped(launchProbe(myProbeGen));
                      }
                      yield* Effect.sleep(args.timing.readyPollHealthyMs);
                    } else {
                      healthySinceMs = null;
                      if (!becameReady) {
                        if (
                          args.protocol === "quic" &&
                          now - attemptStartMs >= args.timing.quicStallMs
                        ) {
                          yield* Deferred.succeed(abortOutcome, { _tag: "FailoverHttp2" });
                          return;
                        }
                        yield* Effect.sleep(args.timing.readyPollStartingMs);
                      } else {
                        consecutiveUnready += 1;
                        if (degradedSinceMs === null) {
                          degradedSinceMs = now;
                        }
                        if (!degraded && consecutiveUnready >= 2) {
                          degraded = true;
                          yield* args.input.onStatus({
                            state: "starting",
                            protocol: args.protocol,
                          });
                        }
                        if (now - degradedSinceMs >= args.timing.postReadyRestartMs) {
                          yield* Deferred.succeed(
                            abortOutcome,
                            args.protocol === "quic"
                              ? { _tag: "FailoverHttp2" }
                              : { _tag: "RetryBackoff", resetBackoff: false },
                          );
                          return;
                        }
                        const sleepMs = degradedPollMs;
                        degradedPollMs = Math.min(degradedPollMs * 2, maxDegradedPollMs);
                        yield* Effect.sleep(sleepMs);
                      }
                    }
                  }
                }).pipe(Effect.forkScoped);

                const exitRace = yield* Effect.raceFirst(
                  Effect.raceFirst(
                    child.exitCode.pipe(
                      Effect.map((code) => ({ _tag: "Exited" as const, code: Number(code) })),
                      Effect.orElseSucceed(() => ({ _tag: "Exited" as const, code: -1 })),
                    ),
                    Deferred.await(abortOutcome).pipe(
                      Effect.map((outcome) => ({ _tag: "Abort" as const, outcome })),
                    ),
                  ),
                  Deferred.await(listenerFailed).pipe(
                    Effect.map(() => ({
                      _tag: "Abort" as const,
                      outcome: { _tag: "Fatal" as const, state: "bind_error" as const },
                    })),
                  ),
                );

                if (exitRace._tag === "Abort") {
                  return exitRace.outcome;
                }

                yield* Fiber.join(stderrFiber).pipe(
                  Effect.timeoutOrElse({ duration: "250 millis", orElse: () => Effect.void }),
                  Effect.ignore,
                );

                for (const line of stderrBuffer.flush()) {
                  const kind = classifyCloudflaredStderrLine(line);
                  if (kind === "auth_error") sawAuthError = true;
                  else if (kind === "metrics_bind_error") sawMetricsBindError = true;
                  else if (kind === "quic_error") sawQuicError = true;
                }

                const now = yield* Clock.currentTimeMillis;
                const resetBackoff =
                  healthySinceMs !== null &&
                  now - healthySinceMs >= args.timing.healthyBackoffResetMs;

                yield* Effect.logWarning("cloudflared exited", {
                  exitCode: exitRace.code,
                  protocol: args.protocol,
                  recentStderr: stderrBuffer.snapshot().slice(-5),
                });

                if (sawAuthError) return { _tag: "Fatal", state: "auth_error" } as const;
                if (sawMetricsBindError) return { _tag: "RetryMetricsPort" } as const;
                if (args.protocol === "quic" && (sawQuicError || !becameReady)) {
                  return { _tag: "FailoverHttp2" } as const;
                }
                return { _tag: "RetryBackoff", resetBackoff } as const;
              }),
            );
          }),
        );
      }),
    );

  return CloudflaredTunnel.of({
    reapOrphanOnStartup,
    clearOrphanRecord,
    run,
  });
});

export class CloudflaredTunnel extends Context.Service<
  CloudflaredTunnel,
  {
    readonly reapOrphanOnStartup: () => Effect.Effect<void, CloudflaredOrphanError>;
    readonly clearOrphanRecord: () => Effect.Effect<void>;
    readonly run: (input: CloudflaredRunInput) => Effect.Effect<void>;
  }
>()("noli/publicIngress/CloudflaredTunnel") {}

export const layer = Layer.effect(CloudflaredTunnel, make());
