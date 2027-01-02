// oxlint-disable effecttsgo/node-builtin-import -- the proxy serves raw sockets, hashes names for their paths, resolves bind sources through symlinks and reads the machine's interfaces.
import type { EnvironmentId, ProjectId, ThreadId } from "@noli/contracts/baseSchemas";
import {
  DOCKER_ACCESS_LIST_MAX,
  DOCKER_DELETION_PREVIEW_MAX,
  DOCKER_PROJECT_REMOVAL_VOLUMES_MAX,
  DOCKER_TOOL_LIST_MAX,
  DOCKER_TOOL_LOG_LINES_MAX,
  DOCKER_TOOL_OUTPUT_MAX_BYTES,
  DockerActionRefused,
  DockerEngineUnavailable,
  DockerNotOwned,
  DockerPolicy as DockerPolicySchema,
  DockerPolicyRefusal,
  DockerPolicyRule as DockerPolicyRuleSchema,
  type DockerPolicyRule,
  type DockerAccessList,
  type DockerAdoptInput,
  type DockerAdoptPreview,
  type DockerAdoptTarget,
  type DockerCleanupRules,
  type DockerProjectRemovalPreview,
  type DockerThreadDeletionPreview,
  type DockerEngineProduct,
  type DockerListAccessInput,
  type DockerLogsChunk,
  type DockerLogsInput,
  type DockerOwner,
  type DockerOwnershipError,
  type DockerPolicyBreaks,
  type DockerResourceKind,
  type DockerRevokeAccessInput,
  type DockerRevokePreview,
  type DockerSetKeepInput,
  type DockerToolListResult,
  type DockerToolLogsInput,
  type DockerToolLogsResult,
  type DockerToolTarget,
} from "@noli/contracts/docker";
import * as AgentThreadEnvironment from "@noli/provider-core/server/AgentThreadEnvironment";
import * as HostProcess from "@noli/shared/HostProcess";
import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";
import * as NodeNet from "node:net";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as ContainerStore from "../containers/ContainerStore.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProjectStore from "../orchestration-v2/ProjectStore.ts";
import * as PortScanner from "../preview/PortScanner.ts";
import * as ServerSettings from "../serverSettings.ts";
import {
  COMPOSE_PROJECT_LABEL,
  dockerContainerUses,
  dockerReplacementName,
} from "./DockerAccess.ts";
import * as DockerApprovals from "./DockerApprovals.ts";
import { DOCKER_APPROVAL_WAITING } from "./DockerApprovals.ts";
import * as DockerBuildKit from "./DockerBuildKit.ts";
import * as DockerDialStdio from "./DockerDialStdio.ts";
import * as DockerEngine from "./DockerEngine.ts";
import * as DockerInventory from "./DockerInventory.ts";
import { dockerLogChunks } from "./DockerLogs.ts";
import * as DockerPolicy from "./DockerPolicy.ts";
import { compareDockerEntries } from "./DockerLanes.ts";
import * as DockerResources from "./DockerResources.ts";
import * as DockerThreadEndpoint from "./DockerThreadEndpoint.ts";
import * as DockerVolumeFiles from "./DockerVolumeFiles.ts";
import * as DockerWindowsPaths from "./DockerWindowsPaths.ts";
import {
  errorResponse,
  ProxyConnection,
  requestFraming,
  takesOver,
  withoutHeaders,
  type BodyFraming,
  type RequestHead,
  type ResponseMode,
} from "./DockerProxyHttp.ts";

class DockerProxyConnectionError extends Schema.TaggedError<DockerProxyConnectionError>()(
  "DockerProxyConnectionError",
  { cause: Schema.Defect() },
) {
  override get message(): string {
    return "A Docker proxy connection broke off.";
  }
}

/** Docker answered a check's lookup with neither the resource nor a 404: nothing was checked. */
class DockerLookupFailed extends Schema.TaggedError<DockerLookupFailed>()("DockerLookupFailed", {
  kind: Schema.String,
  ref: Schema.String,
  status: Schema.Number,
  detail: Schema.String,
}) {
  override get message(): string {
    return `Noli: Docker couldn't look up ${this.kind} ${this.ref} (HTTP ${this.status}${this.detail === "" ? "" : `: ${this.detail}`}), so the call wasn't passed on; try again.`;
  }
}

export class DockerProxyBindError extends Schema.TaggedError<DockerProxyBindError>()(
  "DockerProxyBindError",
  { threadId: Schema.String, cause: Schema.Defect() },
) {
  override get message(): string {
    return "Could not open the thread's Docker socket.";
  }
}

/** What a bound thread's processes get: the socket and the environment that points at it. */
export interface DockerProxyBinding {
  /** On Windows, where no file is the endpoint, its `tcp://127.0.0.1:<port>`. */
  readonly socketPath: string;
  readonly environment: Readonly<Record<string, string>>;
}

/**
 * Delegation lineage for a thread: `none` for non-subagents (zero lineage queries), `known` with
 * active and inactive ancestor thread sets for subagents, or `unavailable` when SQLite could not
 * be read (fail-closed on requests).
 */
export type DelegationLineage =
  | { readonly kind: "none" }
  | {
      readonly kind: "known";
      readonly active: ReadonlySet<ThreadId>;
      readonly inactive: ReadonlySet<ThreadId>;
    }
  | { readonly kind: "unavailable" };

/** Who asks for an ownership change: you through a client, or a thread's agent (MCP). */
export type DockerActor =
  | { readonly kind: "user" }
  | {
      readonly kind: "agent";
      readonly threadId: ThreadId;
      readonly projectId: ProjectId;
      readonly projectScope: boolean;
      readonly isSubagent?: boolean;
      readonly lineage?: DelegationLineage;
    };

export type AgentActor = Extract<DockerActor, { readonly kind: "agent" }>;

/**
 * Shared read visibility check for MCP (`docker_list`, `docker_stats`): own thread, active
 * delegation ancestors under both thread and project scope, and project resources when granted.
 */
export function canAgentReadOwner(
  actor: Pick<AgentActor, "threadId" | "projectId" | "lineage">,
  owner:
    | { readonly kind: "thread"; readonly threadId: ThreadId; readonly projectId: ProjectId }
    | { readonly kind: "project"; readonly projectId: ProjectId }
    | { readonly kind: "user" },
  scope: "thread" | "project",
): boolean {
  if (owner.kind === "thread") {
    if (owner.threadId === actor.threadId) return true;
    return actor.lineage?.kind === "known" && actor.lineage.active.has(owner.threadId);
  }
  if (owner.kind === "project") {
    return scope === "project" && owner.projectId === actor.projectId;
  }
  return false;
}

/** Something the proxy or the watcher did on its own that the thread should hear about. */
export type DockerProxyNotice =
  | {
      readonly kind: "stoppedForBind";
      readonly owner: DockerOwner;
      readonly containerId: string;
      readonly containerName: string;
      /** Bind sources as written that now lead outside what the container may mount. */
      readonly sources: ReadonlyArray<string>;
    }
  | {
      readonly kind: "stoppedForAccess";
      readonly owner: DockerOwner;
      readonly containerId: string;
      readonly containerName: string;
      /** Resources of yours it uses that its thread no longer has access to. */
      readonly resources: ReadonlyArray<string>;
    };

export class DockerProxy extends Context.Service<
  DockerProxy,
  {
    /**
     * Opens the thread's socket for `holder` (a provider session or a terminal), or returns the one
     * already open; idempotent per holder. Null when "Give agents a Docker socket" is off, no
     * engine is found, the thread is unknown or the socket can't be opened (on Windows that gives
     * an address nothing answers at). While any socket is bound the engine is watched.
     */
    readonly hold: (threadId: ThreadId, holder: string) => Effect.Effect<DockerProxyBinding | null>;
    /** Drops `holder`; the socket is unbound once the thread has no holder left. */
    readonly release: (threadId: ThreadId, holder: string) => Effect.Effect<void>;
    /**
     * Closes the socket and every connection on it whatever holds it (archive, delete), and
     * cancels the thread's held requests.
     */
    readonly unbind: (threadId: ThreadId) => Effect.Effect<void>;
    /** Where the thread's socket is or will be on Unix; Windows picks a port for each bind. */
    readonly socketPath: (threadId: ThreadId) => string;
    /** The thread's `DockerProxyBinding.socketPath` while it is bound, else null. */
    readonly boundSocket: (threadId: ThreadId) => string | null;
    /** Containers stopped because a bind source now leads outside: a seam for the thread notice. */
    readonly notices: Stream.Stream<DockerProxyNotice>;
    /** What Adopt would move, and what each item's config breaks under policy. */
    readonly previewAdopt: (
      input: DockerAdoptInput,
    ) => Effect.Effect<DockerAdoptPreview, DockerOwnershipError>;
    /** Moves resources of yours (one, or a compose stack's) to a thread or project. */
    readonly adopt: (input: DockerAdoptInput) => Effect.Effect<void, DockerOwnershipError>;
    /** Returns adopted resources to Yours. */
    readonly releaseAdopted: (
      target: DockerAdoptTarget,
    ) => Effect.Effect<void, DockerOwnershipError>;
    /** Pins or unpins a thread's or project's resource; an agent releases only its own pin. */
    readonly setKeep: (
      input: DockerSetKeepInput,
      actor: DockerActor,
    ) => Effect.Effect<void, DockerOwnershipError>;
    readonly listAccess: (
      input: DockerListAccessInput,
    ) => Effect.Effect<DockerAccessList, DockerEngineUnavailable | DockerActionRefused>;
    /** The thread's own running containers Revoke would stop. */
    readonly previewRevoke: (
      input: DockerRevokeAccessInput,
    ) => Effect.Effect<DockerRevokePreview, DockerOwnershipError>;
    /**
     * Ends the access at once: closes the thread's open exec, attach and log streams on those
     * resources and stops its own containers that use them. Answers what it stopped.
     */
    readonly revokeAccess: (
      input: DockerRevokeAccessInput,
    ) => Effect.Effect<DockerRevokePreview, DockerOwnershipError>;
    /** The agent an MCP session acts as; refused while agents' Docker is off. */
    readonly agentActor: (threadId: ThreadId) => Effect.Effect<AgentActor, DockerActionRefused>;
    /** The thread's resources, and yours it has access to; the rest counted. */
    readonly agentList: (
      actor: AgentActor,
      scope: "thread" | "project",
    ) => Effect.Effect<DockerToolListResult, DockerOwnershipError>;
    /**
     * The calls below check an agent like the thread's socket does: its own, or yours it has
     * access to, asking in the thread for another of yours; another thread's is refused.
     */
    readonly inspect: (
      target: DockerToolTarget,
      actor: DockerActor,
    ) => Effect.Effect<
      { readonly inspect: unknown; readonly truncated: boolean },
      DockerOwnershipError
    >;
    readonly logs: (
      input: DockerToolLogsInput,
      actor: DockerActor,
    ) => Effect.Effect<DockerToolLogsResult, DockerOwnershipError>;
    /** Your view of a container's log: its last lines, then new ones while `follow` holds. */
    readonly logStream: (
      input: DockerLogsInput,
    ) => Stream.Stream<DockerLogsChunk, DockerOwnershipError>;
    /** What it did, in a sentence. */
    readonly containerAction: (
      action: "stop" | "start" | "restart",
      ref: string,
      actor: DockerActor,
    ) => Effect.Effect<string, DockerOwnershipError>;
    readonly remove: (
      target: DockerToolTarget,
      actor: DockerActor,
    ) => Effect.Effect<string, DockerOwnershipError>;
    /** A due removal, rechecked first; `kept` says why it stays (it then moves to the project). */
    readonly removeRecorded: (
      row: DockerResources.DockerResourceRow,
      nowMs: number,
    ) => Effect.Effect<DockerRemovalOutcome, DockerEngineUnavailable>;
    /** A cleanup plan's item, removed now if nothing about it changed since the plan. */
    readonly removePlanned: (
      planned: DockerResources.DockerResourceRow,
    ) => Effect.Effect<DockerRemovalOutcome, DockerEngineUnavailable>;
    /** Stops the thread's running containers for an archive, recording `stopped_by`. */
    readonly suspendThread: (
      rows: ReadonlyArray<DockerResources.DockerResourceRow>,
    ) => Effect.Effect<
      { readonly stopped: ReadonlyArray<string>; readonly removedByDocker: ReadonlyArray<string> },
      DockerEngineUnavailable | DockerActionRefused
    >;
    /** Starts what archive stopped; answers the starts that failed, in words. */
    readonly resumeThread: (
      rows: ReadonlyArray<DockerResources.DockerResourceRow>,
    ) => Effect.Effect<ReadonlyArray<string>, DockerEngineUnavailable | DockerActionRefused>;
    readonly previewThreadDeletion: (
      threadId: ThreadId,
      rules: DockerCleanupRules,
    ) => Effect.Effect<DockerThreadDeletionPreview, DockerOwnershipError>;
    readonly previewProjectRemoval: (
      projectId: ProjectId,
    ) => Effect.Effect<DockerProjectRemovalPreview, DockerOwnershipError>;
  }
>()("noli/docker/DockerProxy") {}

export type DockerRemovalOutcome =
  | { readonly kind: "removed" | "gone" | "skipped" | "unavailable" }
  | { readonly kind: "kept"; readonly reason: string };

/** A thread's row its deletion leaves to the project: a rule off for its kind. */
export function dockerCleanupLeaves(
  row: DockerResources.DockerResourceRow,
  rules: DockerCleanupRules,
): boolean {
  if (row.kind === "tag" || row.keep !== null || row.removeAfterMs !== null) return false;
  if (row.kind === "image" && row.shared) return false;
  return dockerRemovalDelayDays(row.kind, rules) === null;
}

/** Days a deleted thread's resource of this kind waits: null when its rule is off. */
export function dockerRemovalDelayDays(
  kind: DockerResourceKind,
  rules: DockerCleanupRules,
): number | null {
  switch (kind) {
    case "container":
      return rules.containersOnDelete ? 0 : null;
    case "network":
      return rules.networksOnDelete ? 0 : null;
    case "volume":
      return rules.volumesOnDelete;
    case "image":
      return rules.imagesOnDelete;
  }
}

/**
 * A container's log as text: Docker frames stdout and stderr unless it has a TTY. The last
 * `lines`, then the last `bytes` of those, cut at a line start.
 */
export function dockerLogText(
  body: Uint8Array,
  tty: boolean,
  limits: { readonly lines: number; readonly bytes: number },
): DockerToolLogsResult {
  let bytes = Buffer.from(body);
  if (!tty) {
    const parts: Array<Buffer> = [];
    let offset = 0;
    while (offset + 8 <= bytes.length) {
      const size = bytes.readUInt32BE(offset + 4);
      parts.push(bytes.subarray(offset + 8, Math.min(bytes.length, offset + 8 + size)));
      offset += 8 + size;
    }
    bytes = Buffer.concat(parts);
  }
  const ends = bytes.at(-1) === 0x0a;
  let start = 0;
  let seen = 0;
  for (let at = bytes.length - (ends ? 2 : 1); at >= 0; at -= 1) {
    if (bytes[at] !== 0x0a) continue;
    seen += 1;
    if (seen === limits.lines) {
      start = at + 1;
      break;
    }
  }
  let truncated = start > 0;
  if (bytes.length - start > limits.bytes) {
    const cut = bytes.length - limits.bytes;
    const line = bytes.indexOf(0x0a, cut);
    start = line === -1 || line + 1 >= bytes.length ? cut : line + 1;
    truncated = true;
  }
  return { logs: bytes.subarray(start).toString("utf8"), truncated };
}

/**
 * The variables a thread's processes get beside `DOCKER_HOST`. Testcontainers mounts a Docker
 * socket into its Ryuk reaper: the thread's own socket where the engine can bind a host socket
 * file (Linux, Docker Desktop), with Ryuk unprivileged since Java's is privileged by default; on
 * Colima, OrbStack and any engine Noli doesn't identify the bind never connects, so Ryuk is off.
 */
export function dockerAgentEnvironment(
  product: DockerEngineProduct,
  socketPath: string,
): Readonly<Record<string, string>> {
  const host = { DOCKER_HOST: `unix://${socketPath}` };
  return product === "linux" || product === "desktop"
    ? {
        ...host,
        TESTCONTAINERS_DOCKER_SOCKET_OVERRIDE: socketPath,
        TESTCONTAINERS_RYUK_CONTAINER_PRIVILEGED: "false",
      }
    : { ...host, TESTCONTAINERS_RYUK_DISABLED: "true" };
}

/**
 * The same on Windows: the thread's loopback address and the key it lets in. No container can
 * mount that, so Ryuk is off.
 */
export const dockerAgentWindowsEnvironment = (
  endpoint: Pick<DockerThreadEndpoint.ThreadEndpoint, "address" | "credentials">,
): Readonly<Record<string, string>> => ({
  DOCKER_HOST: endpoint.address,
  ...endpoint.credentials,
  TESTCONTAINERS_RYUK_DISABLED: "true",
});

/**
 * What a Windows thread gets when its endpoint can't be opened or its key kept private: a port
 * nothing can listen on. With no `DOCKER_HOST` its clients would find the engine's own pipe.
 */
const DOCKER_OUT_OF_REACH: DockerProxyBinding = {
  socketPath: "tcp://127.0.0.1:0",
  environment: { DOCKER_HOST: "tcp://127.0.0.1:0", TESTCONTAINERS_RYUK_DISABLED: "true" },
};

/**
 * Docker's reference grammar, in the familiar form `RepoTags` uses: `docker.io/` and `library/`
 * dropped, `:latest` when nothing else is named. Null for `--all-tags` (neither tag nor digest).
 */
export function normalizeImageReference(fromImage: string, tag = ""): string | null {
  let rest = fromImage.trim();
  if (rest === "") return null;
  let digest = "";
  const at = rest.indexOf("@");
  if (at >= 0) {
    digest = rest.slice(at + 1);
    rest = rest.slice(0, at);
  }
  let named = "";
  // A colon before the last slash is a registry's port, not a tag.
  const colon = rest.lastIndexOf(":");
  const tagged = colon > rest.lastIndexOf("/");
  if (tagged) {
    named = rest.slice(colon + 1);
    rest = rest.slice(0, colon);
  }
  if (tag !== "") {
    if (tag.startsWith("sha256:")) digest = tag;
    else {
      named = tag;
      digest = "";
    }
  }
  const parts = rest.split("/");
  const domain = parts.length > 1 && /[.:]|^localhost$/.test(parts[0]!) ? parts[0]! : null;
  if (domain === "docker.io" || domain === "index.docker.io") parts.shift();
  if (parts.length === 2 && parts[0] === "library" && (domain === null || parts[0] !== domain)) {
    parts.shift();
  }
  const repository = parts.join("/").toLowerCase();
  if (digest !== "") return `${repository}@${digest}`;
  if (named !== "") return `${repository}:${named}`;
  return tagged || tag !== "" ? `${repository}:latest` : null;
}

/** A tag name as a client writes it, `latest` when none is given. */
const shortImageId = (id: string) => id.replace(/^sha256:/, "").slice(0, 12);

/**
 * Reads a classic build's stream for the step images it made: a step that ran a container ends in
 * a new image; one that used the cache, or the base, names an image that already existed.
 */
export function classicBuildSteps() {
  const made = new Set<string>();
  let ran = false;
  return {
    made: made as ReadonlySet<string>,
    read: (stream: string) => {
      for (const line of stream.split("\n")) {
        if (/^Step \d+\/\d+ : /.test(line)) ran = false;
        else if (line.startsWith(" ---> Running in ")) ran = true;
        else {
          const image = /^ ---> ([0-9a-f]{12,64})\s*$/.exec(line)?.[1];
          if (image !== undefined && ran) made.add(image.slice(0, 12));
        }
      }
    },
  };
}

const tagName = (reference: string) =>
  normalizeImageReference(reference) ?? normalizeImageReference(`${reference}:latest`);

const DEFAULT_DOCKER_POLICY = Schema.decodeSync(DockerPolicySchema)({});
const SOCKET_DIR_HASH = 8;
const SOCKET_THREAD_HASH = 12;
const JSON_BODY_MAX_BYTES = 1024 * 1024;
/** A request that arrives before the engine is listed waits this long for it. */
const ENGINE_WAIT = Duration.seconds(10);
/** Docker's stop waits up to 10 s per container; archive stops a few at once. */
const SUSPEND_CONCURRENCY = 4;
/** Binding waits at most this long to learn the engine's product. */
const BIND_ENGINE_WAIT = Duration.seconds(3);
const NO_DOCKER_CLI =
  "Noli: attaching, exec and builds need docker.exe on this machine, and Noli found none in Docker's own folders or on its PATH.";
/** Unread access isn't no access: whatever needs it is refused with this. */
const ACCESS_UNREAD = "Noli: the Docker access records couldn't be read; try again.";
/** Unread delegation lineage fails closed on requests rather than opening transitive access. */
const LINEAGE_UNAVAILABLE = "Noli: could not verify delegation status for this thread; try again.";
const NO_DELEGATION: DelegationLineage = { kind: "none" };
const CONTAINER_DEP_MAX = 16;
const LINEAGE_WARN_INTERVAL_MS = 60_000;
/** Exec IDs a bound socket remembers, for the calls that follow their create. */
const EXECS_REMEMBERED = 256;
// Gate E1: strip both `codes.noli.*` and `noli.*` (including `noli.managed`) from agent-controlled
// create requests; protection itself is classified solely via ContainerRuntimeResources.
const NOLI_LABEL = /^(?:codes\.noli\.|noli\.)/;
/** A volume Noli made for a request: which request, so its cleanup finds only those. */
const NONCE_LABEL = "codes.noli.nonce";
const toJsonText = (value: unknown): string => JSON.stringify(value) ?? "null";
/** Go's `strings.TrimSpace`: unlike `trim()`, it keeps U+FEFF. */
const GO_TRIM =
  /^[\t\n\v\f\r \u0085\u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000]+|[\t\n\v\f\r \u0085\u00a0\u1680\u2000-\u200a\u2028\u2029\u202f\u205f\u3000]+$/g;
const goTrim = (value: string) => value.replace(GO_TRIM, "");
/** A query flag as Docker reads it: absent is `fallback`; empty, 0, no, false and none are off. */
export const dockerQueryFlag = (query: URLSearchParams, key: string, fallback = false) => {
  const value = query.get(key);
  if (value === null) return fallback;
  return !["", "0", "no", "false", "none"].includes(goTrim(value).toLowerCase());
};
/** Go's zero time, which Docker reads as no `until` at all. */
const GO_ZERO_TIME_MS = Date.parse("0001-01-01T00:00:00Z");
/** Whether `events` ends by itself: an `until` Docker reads as a time after Go's zero. */
export const dockerEventsBounded = (query: URLSearchParams) => {
  const until = goTrim(query.get("until") ?? "");
  if (until === "") return false;
  const seconds = Number(until);
  const ms = Number.isFinite(seconds) ? seconds * 1000 : Date.parse(until);
  // One Docker can't read answers 400, which ends too.
  return Number.isNaN(ms) || ms > GO_ZERO_TIME_MS;
};
const slotKey = (engineId: string, name: string) => `${engineId}\u0000${name}`;
const sha256 = (value: string) => NodeCrypto.createHash("sha256").update(value).digest("hex");

type Json = Record<string, unknown>;
const record = (value: unknown): Json =>
  typeof value === "object" && value !== null && !Array.isArray(value) ? (value as Json) : {};
const text = (value: unknown): string => (typeof value === "string" ? value : "");
const parseJson = (body: Buffer | null): unknown => {
  if (body === null || body.length === 0) return null;
  try {
    return JSON.parse(body.toString("utf8"));
  } catch {
    return null;
  }
};
const timeMs = (value: unknown): number => {
  const parsed = Date.parse(text(value));
  return Number.isNaN(parsed) ? 0 : parsed;
};

/** A bind source as Docker will resolve it: through symlinks, from the nearest existing parent. */
export async function resolveNearest(path: string, darwinHost = false): Promise<string> {
  const initial = darwinHost
    ? DockerPolicy.stripDarwinHostMount(NodePath.resolve(path))
    : NodePath.resolve(path);
  let current = initial;
  const tail: Array<string> = [];
  for (let links = 0; ;) {
    try {
      return NodePath.join(await NodeFSP.realpath(current), ...tail.toReversed());
    } catch (error) {
      if (
        typeof error === "object" &&
        error !== null &&
        "code" in error &&
        error.code === "ENAMETOOLONG"
      ) {
        return "/";
      }
      const parent = NodePath.dirname(current);
      if (parent === current) return initial;
      // A link this user can't follow is there all the same, and Docker runs with more rights: it
      // counts as where it points, never as the folder it sits in. Re-attach `tail` so symlinks
      // inside it are still checked, and fail closed to `/` if resolution exceeds the caps.
      const link = await readLink(current);
      if (link.kind === "unsafe") return "/";
      if (link.kind === "target") {
        if (links >= LINKS_MAX) return "/";
        links++;
        const target = darwinHost ? DockerPolicy.stripDarwinHostMount(link.path) : link.path;
        const next = tail.length === 0 ? target : NodePath.join(target, ...tail.toReversed());
        if (next.length > LINK_PATH_MAX) return "/";
        current = next;
        tail.length = 0;
        continue;
      }
      tail.push(NodePath.basename(current));
      current = parent;
    }
  }
}

/** As many as Linux itself follows. */
const LINKS_MAX = 40;
/** Backstop beside `ENAMETOOLONG` capping re-attached symlink growth (UTF-16 code units). */
const LINK_PATH_MAX = 4096;

/** True when a raw symlink target puts `..` after a named segment (unsafe to collapse lexically). */
const hasInteriorParentRef = (target: string): boolean => {
  let seenSegment = false;
  for (const part of target.split("/")) {
    if (part === "" || part === ".") continue;
    if (part === "..") {
      if (seenSegment) return true;
      continue;
    }
    seenSegment = true;
  }
  return false;
};

type ReadLinkResult =
  | { readonly kind: "none" }
  | { readonly kind: "unsafe" }
  | { readonly kind: "target"; readonly path: string };

/** Where a link points, from the real folder it is in, or unsafe/none. */
const readLink = async (path: string): Promise<ReadLinkResult> => {
  try {
    const target = await NodeFSP.readlink(path);
    if (hasInteriorParentRef(target)) return { kind: "unsafe" };
    return {
      kind: "target",
      path: NodePath.resolve(await NodeFSP.realpath(NodePath.dirname(path)), target),
    };
  } catch {
    return { kind: "none" };
  }
};

/** At most this many of a project's thread worktrees count as inside it for bind mounts. */
const PROJECT_WORKTREES_MAX = 256;

const { isBroadRoot } = DockerPolicy;

/**
 * A recorded thread worktree as a bind root, resolved, or null unless it is a real directory at
 * that path: a symlink put in its place would carry the root anywhere.
 */
export async function trustedWorktreeRoot(
  path: string,
  homes: ReadonlySet<string>,
): Promise<string | null> {
  const absolute = NodePath.resolve(path);
  try {
    if (!(await NodeFSP.lstat(absolute)).isDirectory()) return null;
    const [resolved, parent] = await Promise.all([
      NodeFSP.realpath(absolute),
      NodeFSP.realpath(NodePath.dirname(absolute)),
    ]);
    if (resolved !== NodePath.join(parent, NodePath.basename(absolute))) return null;
    return isBroadRoot(resolved, homes) ? null : resolved;
  } catch {
    return null;
  }
}

/** `trustedWorktreeRoot` on a Windows host, where a junction is the symlink to watch for. */
export async function trustedWindowsWorktreeRoot(
  path: string,
  homes: ReadonlySet<string>,
  files: DockerWindowsPaths.WindowsFiles,
): Promise<string | null> {
  const named = DockerWindowsPaths.windowsSource(path);
  if (named.kind !== "folder") return null;
  const { dirname, basename, join } = NodePath.win32;
  try {
    if (!(await files.lstat(named.path)).isDirectory()) return null;
    const [resolved, parent] = await Promise.all([
      DockerWindowsPaths.resolveWindowsFolder(named.path, files),
      DockerWindowsPaths.resolveWindowsFolder(dirname(named.path), files),
    ]);
    if (resolved === null || parent === null || isBroadRoot(resolved, homes)) return null;
    return DockerWindowsPaths.sameWindowsPath(resolved, join(parent, basename(named.path)))
      ? resolved
      : null;
  } catch {
    return null;
  }
}

const resolveAll = async (
  paths: Iterable<string>,
  darwinHost = false,
): Promise<ReadonlyMap<string, string>> => {
  const unique = [...new Set(paths)];
  const resolved = await Promise.all(unique.map((path) => resolveNearest(path, darwinHost)));
  return new Map(unique.map((path, index) => [path, resolved[index]!] as const));
};

function machineAddresses() {
  const addresses = Object.values(NodeOS.networkInterfaces()).flatMap((entries) => entries ?? []);
  return {
    reachable: addresses.some((entry) => !entry.internal),
    ipv6Loopback: addresses.some((entry) => entry.internal && entry.address === "::1"),
  };
}

const describeOwner = (owner: DockerOwner | null): DockerOwner => owner ?? { kind: "user" };

interface RememberedExec {
  readonly containerId: string;
  /** Approved existing-container/volume policy finding details from `execCreate`. */
  readonly approved: ReadonlyArray<string>;
}

interface TrackedStream {
  readonly containerId: string;
  /** True for `logs -f`, `stats`, and `wait` (closed on expired ancestor, kept for own containers). */
  readonly readOnly: boolean;
}

interface BoundThread {
  readonly threadId: ThreadId;
  readonly projectId: ProjectId;
  readonly isSubagent: boolean;
  readonly rootThreadId: ThreadId | null;
  readonly endpoint: DockerThreadEndpoint.ThreadEndpoint;
  readonly scope: Scope.Closeable;
  /** Provider sessions and terminals of the thread using the socket. */
  readonly holders: Set<string>;
  readonly fibers: Set<Fiber.Fiber<void>>;
  /** Exec IDs made through this socket, their container and approved policy findings. */
  readonly execs: Map<string, RememberedExec>;
  /**
   * One-shot slots, by engine and name (`slotKey`): a container of yours the thread renamed or
   * removed with no replacement yet, which the next create of that name on that engine replaces.
   */
  readonly slots: Map<string, ReplacementSlot>;
  /**
   * Revokes so far, and when each grant (`slotKey(engineId, "<kind>:<id>")`) was last revoked: a
   * remove or rename that was already in flight opens no slot for a container revoked since, even
   * once Docker's own removal has taken its grant out of the mirror too.
   */
  readonly revoked: { count: number; readonly at: Map<string, number> };
  /**
   * Held while slots, revokes and the access mirror change together, and never across I/O: a
   * revoke and a request's slot or rebuild step each see the other whole.
   */
  readonly bookkeeping: Semaphore.Semaphore;
  /** Open log, stats, wait, attach and exec streams, by the container each reads. */
  readonly streams: Map<ProxyConnection, TrackedStream>;
  /** Open `/events` streams (`null` while initial standpoint check is in flight, else active ancestors). */
  readonly eventsStreams: Map<ProxyConnection, ReadonlySet<ThreadId> | null>;
}

interface ReplacementSlot {
  /** The engine the original was on: a create on another engine is never its replacement. */
  readonly engineId: string;
  readonly originalId: string;
  /** What the original used (`volume:<name>`, `network:<id>`, `container:<id>`): the replacement may too. */
  readonly uses: ReadonlySet<string>;
}

interface Request {
  readonly head: RequestHead;
  readonly prefix: string;
  readonly path: string;
  readonly query: URLSearchParams;
  readonly framing: BodyFraming;
  bodyRead: boolean;
}

type Outcome = "next" | "done";

/** The engine and what a thread may touch on it: a socket request's view, or an MCP call's. */
interface Standpoint {
  readonly docker: DockerEngine.DockerConnection;
  readonly engineId: string;
  readonly engineSocket: string;
  readonly rows: ReadonlyMap<string, DockerResources.DockerResourceRow>;
  readonly access: DockerResources.DockerAccessRows;
  /** Noli's volume helpers: never listed, never an owner. */
  readonly helpers: DockerResources.DockerHelpers;
  readonly view: DockerInventory.DockerInventoryView;
  readonly bound: { readonly threadId: ThreadId; readonly projectId: ProjectId };
  readonly projectScope: boolean;
  readonly isSubagent: boolean;
  readonly lineage: DelegationLineage;
}

/** One request's view of the engine and of what the thread may touch. */
interface Session extends Standpoint {
  readonly product: DockerEngineProduct;
  readonly bound: BoundThread;
  /** When the request arrived. */
  readonly nowMs: number;
}

interface Resolved {
  readonly id: string;
  readonly name: string;
  readonly createdAtMs: number;
  readonly json: Json;
}

const make = Effect.gen(function* () {
  const engine = yield* DockerEngine.DockerEngine;
  const inventory = yield* DockerInventory.DockerInventory;
  const resources = yield* DockerResources.DockerResources;
  const volumeFiles = yield* DockerVolumeFiles.DockerVolumeFiles;
  const approvals = yield* DockerApprovals.DockerApprovals;
  const containerStore = yield* Effect.serviceOption(ContainerStore.ContainerStore);
  const isRuntimeResource = (
    engineId: string,
    kind: ContainerStore.ContainerRuntimeResourceKind,
    id: string,
    name = "",
  ) =>
    Option.isSome(containerStore) &&
    (containerStore.value.isRuntimeResource(engineId, kind, id) ||
      (name !== "" && containerStore.value.isRuntimeResource(engineId, kind, name)));
  const settings = yield* ServerSettings.ServerSettingsService;
  const maxRuntimeMode = settings.managedPolicy?.limits?.maxRuntimeMode;
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const projects = yield* ProjectStore.ProjectStoreV2;
  const eventSink = yield* EventSink.EventSinkV2;
  const environmentId: EnvironmentId = yield* (yield* ServerEnvironment.ServerEnvironment)
    .getEnvironmentId;
  const platform = yield* HostProcess.Platform;
  const env = yield* HostProcess.Environment;
  const home = yield* HostProcess.HomeDirectory;
  const userId = yield* HostProcess.UserId;
  const windowsHost = platform === "win32";
  const darwinHost = platform === "darwin";
  const windowsFiles = yield* DockerWindowsPaths.WindowsFiles;
  const findDockerCli = yield* DockerDialStdio.DockerCli;
  /** Where each host path leads; on Windows, only those Noli can be sure of. */
  const resolveHostPaths = (paths: Iterable<string>) =>
    windowsHost ? DockerWindowsPaths.resolveWindowsFolders(paths, windowsFiles) : resolveAll(paths);
  /** Where each bind source leads, stripping at most one macOS VM mount prefix. */
  const resolveBindSources = (paths: Iterable<string>) =>
    windowsHost
      ? DockerWindowsPaths.resolveWindowsFolders(paths, windowsFiles)
      : resolveAll(paths, darwinHost);
  const homes: ReadonlySet<string> =
    home === ""
      ? new Set()
      : new Set(
          windowsHost
            ? [home, ...(yield* Effect.promise(() => resolveHostPaths([home]))).values()]
            : [NodePath.resolve(home), yield* Effect.promise(() => resolveNearest(home))],
        );
  const runFork = Effect.runForkWith(yield* Effect.context<never>());
  const runPromise = Effect.runPromiseWith(yield* Effect.context<never>());
  const buildkit = new DockerBuildKit.BuildKitState();
  const notices = yield* PubSub.unbounded<DockerProxyNotice>();
  const binding = yield* Semaphore.make(1);
  const bound = new Map<ThreadId, BoundThread>();

  // Short and outside the state dir: Unix socket paths stop at 104 to 108 bytes.
  const socketBaseDir =
    (platform === "darwin" ? env.TMPDIR : env.XDG_RUNTIME_DIR) || NodeOS.tmpdir();
  const socketSubpath = NodePath.join(
    `noli-${sha256(environmentId).slice(0, SOCKET_DIR_HASH)}`,
    "d",
  );
  const socketDir = NodePath.join(socketBaseDir, socketSubpath);
  const socketPath = (threadId: ThreadId) =>
    NodePath.join(socketDir, `${sha256(threadId).slice(0, SOCKET_THREAD_HASH)}.sock`);
  // The threads' keys on Windows. Not in Temp, which Windows cleans while a session still runs.
  const keysDir = NodePath.join(
    env.LOCALAPPDATA || NodePath.join(home, "AppData", "Local"),
    `noli-${sha256(environmentId).slice(0, SOCKET_DIR_HASH)}`,
    "docker",
  );

  let cached: { readonly key: string; readonly docker: DockerEngine.DockerConnection } | null =
    null;
  const connectionFor = Effect.fnUntraced(function* (
    status: Extract<DockerInventory.DockerInventoryState["engine"], { status: "connected" }>,
  ) {
    const key = `${status.endpoint.socketPath}\u0000${status.engine.id}`;
    if (cached?.key === key) return cached.docker;
    const docker = yield* engine.connect(status.endpoint);
    cached = { key, docker };
    return docker;
  });

  const policyFor = (projectId: ProjectId) =>
    settings.getSettings.pipe(
      Effect.map((current) => current.dockerPolicy),
      Effect.orElseSucceed(() => DEFAULT_DOCKER_POLICY),
      Effect.map((policy) => ({ policy, ...DockerPolicy.resolveDockerPolicy(policy, projectId) })),
    );

  /**
   * The thread's project and the directories its binds may come from (unresolved): its own
   * worktree, and its project's roots.
   */
  const threadRoots = Effect.fnUntraced(function* (threadId: ThreadId) {
    const shell = yield* projections
      .getThreadShell(threadId)
      .pipe(Effect.orElseSucceed(() => null));
    if (shell === null) return null;
    const project = yield* projects
      .get(shell.projectId)
      .pipe(Effect.orElseSucceed(() => Option.none()));
    const workspaceRoot = Option.getOrUndefined(project)?.workspaceRoot;
    const lineage = (
      shell as {
        readonly lineage?: {
          readonly relationshipToParent?: string | null;
          readonly sideChat?: boolean;
          readonly workflowStep?: boolean;
          readonly rootThreadId?: ThreadId | null;
        };
      }
    ).lineage;
    const isSubagent =
      lineage?.relationshipToParent === "subagent" &&
      lineage.sideChat !== true &&
      lineage.workflowStep !== true;
    return {
      projectId: shell.projectId,
      worktree: shell.worktreePath || null,
      roots: workspaceRoot ? [workspaceRoot] : [],
      isSubagent,
      rootThreadId: lineage?.rootThreadId ?? null,
    };
  });

  let lastLineageWarnMs = 0;

  const ancestorsToLineage = (
    ancestors: ReadonlyArray<ProjectionStore.DelegationAncestor>,
  ): DelegationLineage => {
    const active = new Set<ThreadId>();
    const inactive = new Set<ThreadId>();
    for (const ancestor of ancestors) {
      if (ancestor.active) active.add(ancestor.threadId);
      else inactive.add(ancestor.threadId);
    }
    return { kind: "known", active, inactive };
  };

  /** Active and inactive ancestors for a subagent; non-subagents return `none` with zero queries. */
  const lineageFor = Effect.fnUntraced(function* (threadId: ThreadId, isSubagent: boolean) {
    if (!isSubagent) return NO_DELEGATION;
    return yield* projections.listDelegationAncestors(threadId).pipe(
      Effect.map(ancestorsToLineage),
      Effect.catch((cause) =>
        Effect.gen(function* () {
          const nowMs = yield* Clock.currentTimeMillis;
          if (nowMs - lastLineageWarnMs >= LINEAGE_WARN_INTERVAL_MS) {
            lastLineageWarnMs = nowMs;
            yield* Effect.logWarning(
              "Could not read Docker delegation lineage; refusing ancestor access.",
              cause,
            );
          }
          return { kind: "unavailable" } satisfies DelegationLineage;
        }),
      ),
    );
  });

  /** Refreshes live lineage, inventory, rows and access after a wait or before streaming. */
  const refreshStandpoint = Effect.fnUntraced(function* <S extends Standpoint>(standpoint: S) {
    const lineage = yield* lineageFor(standpoint.bound.threadId, standpoint.isSubagent);
    const view = yield* inventory.view;
    const rows = yield* resources.rows(standpoint.engineId);
    const access = yield* resources
      .access(standpoint.engineId)
      .pipe(Effect.orElseSucceed(() => standpoint.access));
    return {
      ...standpoint,
      lineage,
      view,
      rows,
      access,
    } satisfies Standpoint as S;
  });

  /** Whether the thread's mode asks, read when a question would be raised: a thread can switch. */
  const threadAsks = (threadId: ThreadId) =>
    projections.getThreadShell(threadId).pipe(
      Effect.map(
        (shell) => shell === null || DockerPolicy.dockerAsksIn(shell.runtimeMode, maxRuntimeMode),
      ),
      Effect.orElseSucceed(() => true),
    );

  const isMissingPath = (error: unknown) =>
    typeof error === "object" &&
    error !== null &&
    "code" in error &&
    (error.code === "ENOENT" || error.code === "ENOTDIR");
  const pathMayExist = (path: string) =>
    NodeFSP.lstat(path).then(
      () => true,
      (error: unknown) => !isMissingPath(error),
    );
  const engineSocketSet = async (engineSocket: string) => {
    if (windowsHost) {
      // Every pipe is refused by its name; these are the engine's sockets that are files.
      const folders = DockerWindowsPaths.windowsEngineFolders(home, env.LOCALAPPDATA);
      return new Set([...folders, ...(await resolveHostPaths(folders)).values()]);
    }
    const podmanMachineDir =
      home === ""
        ? null
        : NodePath.join(home, ".local", "share", "containers", "podman", "machine");
    const darwinXdgDir = darwinHost ? DockerPolicy.normalizeRuntimeDir(env.XDG_RUNTIME_DIR) : null;
    const darwinXdgDockerSock = darwinXdgDir === null ? null : `${darwinXdgDir}/docker.sock`;
    const darwinXdgPodmanDir = darwinXdgDir === null ? null : `${darwinXdgDir}/podman`;
    const darwinXdgPodmanSock =
      darwinXdgPodmanDir === null ? null : `${darwinXdgPodmanDir}/podman.sock`;
    const [rawResolvedEndpoint, hasPodmanMachine, hasDarwinXdgDocker, hasDarwinXdgPodman] =
      await Promise.all([
        engineSocket === "" ? Promise.resolve(null) : resolveNearest(engineSocket, darwinHost),
        // Podman Machine lives under `~/.local/share`; include it only when present so non-Podman
        // hosts don't hard-refuse `~/.local` or `~/.local/share`.
        podmanMachineDir === null ? Promise.resolve(false) : pathMayExist(podmanMachineDir),
        // On macOS, probe explicit `$XDG_RUNTIME_DIR` sockets only so unrelated `XDG_RUNTIME_DIR`
        // values (such as `/tmp`) aren't hard-refused when no engine socket exists there.
        darwinXdgDockerSock === null ? Promise.resolve(false) : pathMayExist(darwinXdgDockerSock),
        darwinXdgPodmanSock === null ? Promise.resolve(false) : pathMayExist(darwinXdgPodmanSock),
      ]);
    // Drop `/` so a looping or unresolvable socket path never turns the engine denylist into `/`.
    const resolvedEndpoint = rawResolvedEndpoint === "/" ? null : rawResolvedEndpoint;
    const discovered: Array<string> = [
      ...(resolvedEndpoint !== null && resolvedEndpoint !== engineSocket ? [resolvedEndpoint] : []),
      ...(hasPodmanMachine && podmanMachineDir !== null
        ? [podmanMachineDir, NodePath.join(podmanMachineDir, "podman.sock")]
        : []),
      ...(hasDarwinXdgDocker && darwinXdgDockerSock !== null ? [darwinXdgDockerSock] : []),
      ...(hasDarwinXdgPodman && darwinXdgPodmanDir !== null && darwinXdgPodmanSock !== null
        ? [darwinXdgPodmanDir, darwinXdgPodmanSock]
        : []),
    ];
    const runtimeDirs = darwinHost
      ? []
      : [
          ...(env.XDG_RUNTIME_DIR ? [env.XDG_RUNTIME_DIR] : []),
          ...(userId !== undefined && Number.isInteger(userId) && userId >= 0
            ? [`/run/user/${userId}`]
            : []),
          ...[engineSocket, resolvedEndpoint]
            .map((path) => DockerPolicy.runUserRuntimeDir(path))
            .filter((dir): dir is string => dir !== null),
        ];
    const written = DockerPolicy.dockerEngineSocketPaths({
      home,
      endpointSocket: engineSocket,
      discovered,
      runtimeDirs,
    });
    const resolved = await resolveAll(
      written.filter((path) => path !== engineSocket && path !== resolvedEndpoint),
      darwinHost,
    );
    const all = [
      ...written,
      ...(resolvedEndpoint === null ? [] : [resolvedEndpoint]),
      ...[...resolved.values()].filter((path) => path !== "/"),
    ];
    return new Set([...all, ...all.map((path) => DockerPolicy.canonicalRunPath(path))]);
  };

  const rowOf = (session: Standpoint, kind: DockerResources.DockerRowKind, id: string) =>
    session.rows.get(DockerResources.dockerRowKey(kind, id));

  /** The row's owner while it still names this resource (a volume by name and CreatedAt). */
  const ownerOf = (
    session: Standpoint,
    kind: "container" | "image" | "volume" | "network",
    resolved: Pick<Resolved, "id" | "createdAtMs">,
  ) => {
    const row = rowOf(session, kind, resolved.id);
    if (row === undefined) return null;
    if (kind === "volume" && row.createdAtMs !== resolved.createdAtMs) return null;
    return row;
  };

  const inScope = (session: Standpoint, owner: DockerResources.DockerRowOwner | null | undefined) =>
    owner != null &&
    ((owner.kind === "thread" && owner.threadId === session.bound.threadId) ||
      (owner.kind === "project" &&
        session.projectScope &&
        owner.projectId === session.bound.projectId));

  const INSPECT_PATHS = {
    container: (ref: string) => `/containers/${encodeURIComponent(ref)}/json`,
    image: (ref: string) => `/images/${ref}/json`,
    volume: (ref: string) => `/volumes/${encodeURIComponent(ref)}`,
    network: (ref: string) => `/networks/${encodeURIComponent(ref)}`,
  } as const;

  const inspected = (
    kind: "container" | "image" | "volume" | "network",
    answer: { readonly status: number; readonly body: unknown },
  ) => {
    if (answer.status !== 200) return null;
    const json = record(answer.body);
    const resolved: Resolved =
      kind === "volume"
        ? { id: text(json.Name), name: text(json.Name), createdAtMs: timeMs(json.CreatedAt), json }
        : {
            id: text(json.Id),
            name:
              kind === "image"
                ? text((json.RepoTags as Array<unknown> | undefined)?.[0])
                : text(json.Name).replace(/^\//, ""),
            createdAtMs: timeMs(json.Created),
            json,
          };
    return resolved.id === "" ? null : resolved;
  };

  const isBuiltIn = (network: Resolved) =>
    DockerPolicy.isBuiltInNetwork(network.name, text(network.json.Driver));

  /** What a name, ID or ID prefix names now, or null when nothing does. */
  const resolve = Effect.fnUntraced(function* (
    session: Pick<Standpoint, "docker">,
    kind: "container" | "image" | "volume" | "network",
    ref: string,
  ) {
    return inspected(
      kind,
      yield* session.docker.send(`inspect ${kind}`, "GET", INSPECT_PATHS[kind](ref)),
    );
  });

  /**
   * `resolve` for a check before a call is forwarded: only Docker's 404 means missing; any other
   * answer fails with DockerLookupFailed (a 502 to the client) rather than skipping the check.
   */
  const lookup = Effect.fnUntraced(function* (
    session: Pick<Standpoint, "docker">,
    kind: "container" | "image" | "volume" | "network",
    ref: string,
  ) {
    const answer = yield* session.docker.send(`inspect ${kind}`, "GET", INSPECT_PATHS[kind](ref));
    if (answer.status === 404) return null;
    const found = inspected(kind, answer);
    if (found !== null) return found;
    return yield* new DockerLookupFailed({
      kind,
      ref,
      status: answer.status,
      detail: text(record(answer.body).message),
    });
  });

  const notOwned = (resource: string, owner: DockerOwner | null) =>
    new DockerNotOwned({ resource, owner: describeOwner(owner) }).message;

  const respond = (conn: ProxyConnection, request: Request, status: number, message: string) =>
    Effect.promise(async (): Promise<Outcome> => {
      // An unread body would be read as the next request; the connection ends instead.
      const close = !request.bodyRead && request.framing.kind !== "none";
      await conn.respond(errorResponse(status, message, close)).catch(() => undefined);
      if (close) conn.clientSocket.end();
      return close ? "done" : "next";
    });
  const refuse = (conn: ProxyConnection, request: Request, message: string) =>
    respond(conn, request, 403, message);

  /** Resolves when the client's socket closes: a held request's caller stopped waiting. */
  const clientGone = (conn: ProxyConnection) =>
    Effect.callback<void>((resume) => {
      const socket = conn.clientSocket;
      if (socket.destroyed || socket.readableEnded) {
        resume(Effect.void);
        return;
      }
      // The server is half-open, so a client that died shows as `end` before any `close`.
      const onGone = () => resume(Effect.void);
      socket.once("end", onGone);
      socket.once("close", onGone);
      return Effect.sync(() => {
        socket.off("end", onGone);
        socket.off("close", onGone);
      });
    });

  const POLICY_RULES = new Set<string>(DockerPolicyRuleSchema.literals);
  const isPolicyRule = (rule: string): rule is DockerPolicyRule => POLICY_RULES.has(rule);

  /**
   * Holds a request while the thread asks; races the ask with the client's socket ending. The
   * answer, or the refusal message (already noticed in the thread when it is news).
   */
  const holdFor = Effect.fnUntraced(function* (
    session: Standpoint,
    input: Omit<DockerApprovals.DockerAskInput, "threadId" | "projectId">,
    conn: ProxyConnection | undefined,
  ) {
    const { threadId } = session.bound;
    const asking = approvals.ask({ threadId, projectId: session.bound.projectId, ...input });
    const answer =
      conn === undefined
        ? yield* asking
        : yield* Effect.raceFirst(
            asking,
            clientGone(conn).pipe(
              Effect.as({ kind: "refused", message: DOCKER_APPROVAL_WAITING } as const),
            ),
          );
    if (answer.kind === "refused") {
      if (answer.message !== DOCKER_APPROVAL_WAITING && !answer.message.includes("socket closed")) {
        yield* approvals.notice(threadId, answer.message);
      }
      return { refusal: answer.message } as const;
    }
    // A socket request passes only while its socket is still bound; an MCP call has none.
    if ("endpoint" in session.bound && bound.get(threadId) !== session.bound) {
      return {
        refusal: `Noli: the thread's Docker socket closed before ${input.detail.operation}.`,
      } as const;
    }
    return { answer: answer.answer } as const;
  });

  /**
   * Decides a policy verdict, holding the request on Ask while the thread asks. `evaluate` runs
   * again once allowed, outside any lock: an answer passes only while the socket is still bound
   * and the rules ask for nothing beyond what was approved. The final verdict, or the refusal.
   */
  const decide = Effect.fnUntraced(function* (
    session: Session,
    evaluate: Effect.Effect<DockerPolicy.DockerPolicyVerdict>,
    request: {
      readonly operation: string;
      readonly resource: string;
      /** The call and its body: what makes a later request "the same request". */
      readonly key: string;
      /** The client's connection; a Solve is interrupted through its signal instead. */
      readonly conn?: ProxyConnection;
    },
  ) {
    const { threadId } = session.bound;
    const verdict = yield* evaluate;
    if (verdict.kind === "allow") return { verdict, approved: [], waited: false } as const;
    const breaks = verdict.findings.map((finding) => finding.detail);
    if (verdict.kind === "refuse") {
      const [first] = verdict.findings;
      const message = new DockerPolicyRefusal({
        rule: first?.rule ?? "policy",
        detail: `${request.operation} was refused by the Docker rules: it would ${breaks.join("; ")}.`,
      }).message;
      yield* approvals.notice(threadId, message);
      return { refusal: message } as const;
    }
    if (!(yield* threadAsks(threadId))) {
      return {
        verdict: {
          kind: "allow",
          bindRoots: verdict.bindRoots,
        } satisfies DockerPolicy.DockerPolicyVerdict,
        approved: breaks,
        waited: false,
      } as const;
    }
    const held = yield* holdFor(
      session,
      {
        detail: {
          operation: request.operation,
          resource: request.resource,
          ...(verdict.findings[0] === undefined ? {} : { rule: verdict.findings[0].rule }),
          breaks,
          asks: DockerPolicy.dockerApprovalAsks(verdict.findings),
        },
        // Always would save a rule or a folder and still ask the next time.
        ...(verdict.findings.some((finding) => finding.onceOnly === true)
          ? { answers: ["allowOnce", "decline"] as const }
          : {}),
        key: `${threadId}\u0000${request.key}`,
        needs: breaks,
        allowance: {
          kind: "rules",
          rules: verdict.findings.map((finding) => finding.rule).filter(isPolicyRule),
          bindRoots: verdict.askedBinds,
        },
      },
      request.conn,
    );
    if ("refusal" in held) return { refusal: held.refusal } as const;
    const again = yield* recheckPolicy(session, evaluate, breaks, request.operation);
    if ("refusal" in again) return { refusal: again.refusal } as const;
    return { verdict: again.verdict, approved: breaks, waited: true } as const;
  });

  /**
   * The rules applied again after a wait: they may ask only for what was approved (`approved`,
   * the findings' details). The verdict to go on with, or the refusal (noticed when refused).
   */
  const recheckPolicy = Effect.fnUntraced(function* (
    session: Standpoint,
    evaluate: Effect.Effect<DockerPolicy.DockerPolicyVerdict>,
    approved: ReadonlyArray<string>,
    operation: string,
  ) {
    const again = yield* evaluate;
    const details = (findings: ReadonlyArray<{ readonly detail: string }>) =>
      findings.map((finding) => finding.detail).join("; ");
    if (again.kind === "refuse") {
      const message = `Noli: ${operation} was refused by the Docker rules after the answer: it would ${details(again.findings)}.`;
      yield* approvals.notice(session.bound.threadId, message);
      return { refusal: message } as const;
    }
    if (again.kind === "allow") return { verdict: again } as const;
    const beyond = again.findings.filter((finding) => !approved.includes(finding.detail));
    if (beyond.length > 0) {
      return {
        refusal: `Noli: ${operation} now needs more than was approved (it would ${details(beyond)}); run it again to ask.`,
      } as const;
    }
    return {
      verdict: {
        kind: "allow",
        bindRoots: again.bindRoots,
      } satisfies DockerPolicy.DockerPolicyVerdict,
    } as const;
  });

  /** Everything of yours in a compose stack an access question covers: containers, networks, named volumes. */
  const stackOf = (view: DockerInventory.DockerInventoryView, project: string) => {
    const members: Array<DockerInventory.DockerEntry> = [];
    for (const entry of view.entries.values()) {
      if (
        entry.kind !== "image" &&
        entry.owner.kind === "user" &&
        entry.composeProject === project
      ) {
        members.push(entry);
      }
    }
    return members;
  };

  /**
   * Allow for this thread, run when you answer: the targets as asked (a volume only while it is
   * still the one asked about) and each stack's resources that are yours at that moment.
   */
  const grantFor = Effect.fn("DockerProxy.grantAccess")(
    function* (
      engineId: string,
      threadId: ThreadId,
      targets: ReadonlyArray<AccessTarget>,
      stacks: ReadonlyArray<string>,
    ) {
      const view = yield* inventory.view;
      const status = view.state.engine;
      const listed = status?.status === "connected" && status.engine.id === engineId;
      const access = yield* resources.access(engineId);
      const rows = yield* resources.rows(engineId);
      const now = yield* Clock.currentTimeMillis;
      const items = new Map<string, AccessTarget>();
      for (const target of targets) {
        const entry = listed
          ? view.entries.get(DockerInventory.dockerEntryKey(target.kind, target.id))
          : undefined;
        // One the watcher hasn't listed (yet) is granted as asked, while no row makes it another's.
        if (entry === undefined) {
          if (!rows.has(DockerResources.dockerRowKey(target.kind, target.id))) {
            items.set(DockerInventory.dockerEntryKey(target.kind, target.id), target);
          }
          continue;
        }
        if (entry.owner.kind !== "user") continue;
        if (target.kind === "volume" && entry.createdAtMs !== target.createdAtMs) continue;
        items.set(DockerInventory.dockerEntryKey(entry.kind, entry.id), entryTarget(entry));
      }
      for (const project of listed ? stacks : []) {
        for (const entry of stackOf(view, project)) {
          items.set(DockerInventory.dockerEntryKey(entry.kind, entry.id), entryTarget(entry));
        }
      }
      const grants = [...items.values()]
        .filter(
          (entry) => !access.get(DockerResources.dockerRowKey(entry.kind, entry.id))?.has(threadId),
        )
        .map((entry): DockerResources.DockerAccessRow => ({
          engineId,
          threadId,
          kind: entry.kind,
          dockerId: entry.id,
          createdAtMs: entry.createdAtMs,
          grantedAtMs: now,
          startChecked: false,
          bindRoots: [],
          replacementOf: null,
        }));
      yield* resources.grantAccess(grants);
    },
    Effect.catch((cause) => Effect.logWarning("Could not record Docker access.", cause)),
  );

  const listText = (items: ReadonlyArray<string>) =>
    items.length <= 1 ? (items[0] ?? "") : `${items.slice(0, -1).join(", ")} and ${items.at(-1)}`;

  /**
   * Holds a call that names resources of yours and asks for access to them, and to the stacks
   * they belong to: Allow for this thread or Decline. The question lists what each of them
   * breaks under policy, since an agent that can exec into a privileged container is root.
   */
  const askAccess = Effect.fnUntraced(function* (
    session: Session,
    conn: ProxyConnection,
    request: Request,
    targets: ReadonlyArray<AccessTarget>,
    operation: string,
    body = "",
  ) {
    if (yield* threadAsks(session.bound.threadId)) {
      const question = yield* accessQuestion(
        session,
        targets,
        operation,
        `${session.bound.threadId}\u0000${requestKey(request, body)}`,
      );
      const held = yield* holdFor(session, question, conn);
      if ("refusal" in held) {
        return { refused: yield* refuse(conn, request, held.refusal) } as const;
      }
    } else {
      yield* grantUnasked(session, targets);
    }
    const missing = targets.filter(
      (target) => accessOf(session, target.kind, target) === undefined,
    );
    if (missing.length > 0) {
      return {
        refused: yield* refuse(conn, request, accessChanged(missing)),
      } as const;
    }
    return { allowed: true } as const;
  });

  const stacksOf = (targets: ReadonlyArray<AccessTarget>) => [
    ...new Set(targets.flatMap((target) => target.compose ?? [])),
  ];

  /** Where the thread's mode doesn't ask: access recorded as Allow for this thread records it. */
  const grantUnasked = (who: Standpoint, targets: ReadonlyArray<AccessTarget>) =>
    grantFor(who.engineId, who.bound.threadId, targets, stacksOf(targets));

  const accessChanged = (missing: ReadonlyArray<AccessTarget>) =>
    `Noli: ${listText(missing.map((target) => `${target.kind} ${target.name}`))} changed before access was recorded; run it again to ask.`;

  /** The access question for `targets` and the stacks they belong to, with what each breaks. */
  const accessQuestion = Effect.fnUntraced(function* (
    session: Standpoint,
    targets: ReadonlyArray<AccessTarget>,
    operation: string,
    key: string,
  ) {
    const { threadId } = session.bound;
    const stacks = stacksOf(targets);
    const listed = new Map<string, AccessTarget>();
    for (const target of targets) listed.set(`${target.kind}:${target.id}`, target);
    const stackMembers = stacks.map((project) => {
      const members = stackOf(session.view, project);
      for (const entry of members) listed.set(`${entry.kind}:${entry.id}`, entryTarget(entry));
      return { name: project, members: members.map((entry) => entry.name) };
    });
    const described = yield* describeBreaks(
      { threadId, projectId: session.bound.projectId },
      session.docker,
      session.engineSocket,
      [...listed.values()],
    );
    const breaks = described
      .filter((item) => item.breaks.length > 0)
      .map((item) => `${item.name} would ${item.breaks.join(", ")}`);
    const named = listText(targets.map((target) => `your ${target.kind} ${target.name}`));
    const stackText =
      stacks.length === 0
        ? ""
        : ` and ${targets.length === 1 ? "its" : "their"} compose ${stacks.length === 1 ? "stack" : "stacks"} ${listText(stacks)}`;
    return {
      detail: {
        operation,
        resource: listText(targets.map((target) => `${target.kind} ${target.name}`)),
        rule: "access",
        breaks,
        asks: DockerPolicy.dockerStackAsks(stackMembers),
      },
      key,
      needs: [],
      allowance: {
        kind: "access",
        grant: grantFor(session.engineId, threadId, targets, stacks),
        covered: Effect.sync(() =>
          targets.every((target) => accessOf(session, target.kind, target) !== undefined),
        ),
      },
      answers: ["allowThread", "decline"],
      prompt: `Give this thread access to ${named}${stackText}?${breaks.length > 0 ? ` Under the Docker rules, ${breaks.join("; ")}.` : ""}`,
      declined: `Noli: you declined giving this thread access to ${named}${stackText}.`,
    } satisfies Omit<DockerApprovals.DockerAskInput, "threadId" | "projectId">;
  });

  /** Removing your volume asks each time the mode asks, access or not: its data goes with it. */
  const askRemoveVolume = Effect.fnUntraced(function* (
    session: Session,
    conn: ProxyConnection,
    request: Request,
    volume: Resolved,
  ) {
    if (!(yield* threadAsks(session.bound.threadId))) return { allowed: true } as const;
    const held = yield* holdFor(
      session,
      removeVolumeQuestion(
        volume,
        `${session.bound.threadId}\u0000${requestKey(request, `${volume.createdAtMs}`)}`,
      ),
      conn,
    );
    if ("refusal" in held) return { refused: yield* refuse(conn, request, held.refusal) } as const;
    const now = yield* resolve(session, "volume", volume.name);
    if (now === null || now.createdAtMs !== volume.createdAtMs) {
      return { refused: yield* refuse(conn, request, volumeChanged(volume)) } as const;
    }
    return { allowed: true } as const;
  });

  const removeVolumeQuestion = (volume: Resolved, key: string) =>
    ({
      detail: {
        operation: `removing your volume ${volume.name}`,
        resource: `volume ${volume.name}`,
        rule: "removeVolume",
        breaks: [],
      },
      key,
      needs: [],
      allowance: { kind: "none" },
      answers: ["allowOnce", "decline"],
      prompt: `Remove your volume ${volume.name}? Its data goes with it.`,
      declined: `Noli: you declined removing your volume ${volume.name}.`,
    }) satisfies Omit<DockerApprovals.DockerAskInput, "threadId" | "projectId">;
  const volumeChanged = (volume: Resolved) =>
    `Noli: volume ${volume.name} changed while waiting for the answer, so it wasn't removed.`;

  /** What makes a later request the same: its method, path, query and body. */
  const requestKey = (request: Request, body: string) =>
    `${request.head.method} ${request.path}?${request.query.toString()}\u0000${sha256(body)}`;

  /** Settles a policy verdict: the allowing verdict, or the refusal already sent. */
  const settle = Effect.fnUntraced(function* (
    session: Session,
    conn: ProxyConnection,
    request: Request,
    evaluate: Effect.Effect<DockerPolicy.DockerPolicyVerdict>,
    operation: string,
    resource: string,
    body = "",
  ) {
    const decided = yield* decide(session, evaluate, {
      operation,
      resource,
      key: requestKey(request, body),
      conn,
    });
    if ("refusal" in decided) {
      return { refused: yield* refuse(conn, request, decided.refusal) } as const;
    }
    return {
      verdict: decided.verdict,
      approved: decided.approved,
      waited: decided.waited,
    } as const;
  });

  /** Docker's CLI, looked for until it is found; only a Windows host needs it. */
  let dockerCli: string | null = null;
  const canTakeOver = Effect.suspend(() =>
    !windowsHost || dockerCli !== null
      ? Effect.succeed(true)
      : Effect.promise(() => findDockerCli(env)).pipe(
          Effect.map((found) => (dockerCli = found) !== null),
        ),
  );

  const forward = (
    conn: ProxyConnection,
    request: Request,
    options: {
      readonly path?: string;
      readonly query?: URLSearchParams;
      readonly body?: Buffer;
      readonly mode?: ResponseMode;
    } = {},
  ) =>
    Effect.promise(async () => {
      const query = options.query ?? request.query;
      const search = query.toString();
      const target = `${request.prefix}${options.path ?? request.path}${search === "" ? "" : `?${search}`}`;
      const body =
        options.body !== undefined
          ? ({ kind: "buffer", data: options.body } as const)
          : request.bodyRead || request.framing.kind === "none"
            ? ({ kind: "none" } as const)
            : ({ kind: "stream", framing: request.framing } as const);
      request.bodyRead = true;
      return conn.forward({ ...request.head, target }, body, options.mode ?? { kind: "pass" });
    });
  /** Sends a held create answer, after its rows are written. */
  const release = (conn: ProxyConnection) => Effect.promise(() => conn.release());
  const outcomeOf = (result: { readonly finished: boolean }): Outcome =>
    result.finished ? "done" : "next";
  const pass = (conn: ProxyConnection, request: Request, mode?: ResponseMode) =>
    passTo(conn, request, undefined, mode);
  /** The call's path with the checked resource's ID for the name or prefix the client sent. */
  const pathTo = (request: Request, kind: "containers" | "networks", id: string) =>
    request.path.replace(new RegExp(`^/${kind}/[^/]+`), `/${kind}/${encodeURIComponent(id)}`);
  /** Passes a call to the resource as checked, by ID: its name could name another by now. */
  const passTo = Effect.fnUntraced(function* (
    conn: ProxyConnection,
    request: Request,
    path: string | undefined,
    mode?: ResponseMode,
  ) {
    if (mode !== undefined && takesOver(mode) && !(yield* canTakeOver)) {
      return yield* respond(conn, request, 502, NO_DOCKER_CLI);
    }
    const result = yield* forward(conn, request, {
      ...(path === undefined ? {} : { path }),
      ...(mode === undefined ? {} : { mode }),
    });
    return outcomeOf(result);
  });
  /** Docker's own 404, answered here: the name passed on could name something new by then. */
  const noSuch = (conn: ProxyConnection, request: Request, message: string) =>
    respond(conn, request, 404, message);
  const noSuchContainer = (conn: ProxyConnection, request: Request, ref: string) =>
    noSuch(conn, request, `No such container: ${ref}`);

  /**
   * The request's JSON body, or the 413 / 400 already sent. `keys` are the fields the proxy reads:
   * one spelled in another case is refused rather than rewritten, since Docker would apply it
   * unchecked and every client sends Docker's own spelling.
   */
  const readJson = Effect.fnUntraced(function* (
    conn: ProxyConnection,
    request: Request,
    keys: DockerPolicy.DockerKeyShape,
  ) {
    const raw = yield* Effect.promise(() => conn.readBody(request.framing, JSON_BODY_MAX_BYTES));
    if (raw === null) {
      return {
        refused: yield* respond(conn, request, 413, "Noli: request bodies are limited to 1 MiB."),
      } as const;
    }
    request.bodyRead = true;
    if (raw.length === 0) return { body: {} as Json } as const;
    const parsed = parseJson(raw);
    if (parsed === null || typeof parsed !== "object") {
      return {
        refused: yield* respond(conn, request, 400, "Noli: the request body isn't JSON."),
      } as const;
    }
    const miscased = DockerPolicy.dockerMiscasedKey(parsed, keys);
    if (miscased !== null) {
      return {
        refused: yield* respond(
          conn,
          request,
          400,
          `Noli: the request body's ${miscased} differs only in case from a field Docker reads; spell it as Docker's API does.`,
        ),
      } as const;
    }
    return { body: parsed as Json } as const;
  });

  /**
   * A row landing after its thread's socket was unbound may come after the thread's deletion ran
   * (a create still in flight): it goes to the project, or stays yours once the project is gone,
   * and a tag-only row is dropped.
   */
  const landedRow = Effect.fnUntraced(function* (row: DockerResources.DockerResourceRow) {
    if (row.owner.kind !== "thread" || bound.has(row.owner.threadId)) return row;
    const thread = yield* projections
      .findThread(row.owner.threadId)
      .pipe(Effect.orElseSucceed(() => null));
    if (thread !== null && thread.deletedAt === null) return row;
    if (row.kind === "tag") return null;
    const project = yield* projects
      .get(row.owner.projectId)
      .pipe(Effect.orElseSucceed(() => Option.none()));
    return Option.isNone(project)
      ? null
      : { ...row, owner: { kind: "project", projectId: row.owner.projectId } as const };
  });

  const writeRow = (row: DockerResources.DockerResourceRow) =>
    landedRow(row).pipe(
      Effect.flatMap((landed) => (landed === null ? Effect.void : resources.record(landed))),
      Effect.catch((cause) =>
        Effect.logWarning("Could not record a Docker resource; it stays the user's.", cause),
      ),
    );

  const newRow = (
    session: Session,
    kind: DockerResources.DockerRowKind,
    dockerId: string,
    fields: Partial<DockerResources.DockerResourceRow> = {},
  ): DockerResources.DockerResourceRow => ({
    engineId: session.engineId,
    kind,
    dockerId,
    createdAtMs: session.nowMs,
    owner: {
      kind: "thread",
      threadId: session.bound.threadId,
      projectId: session.bound.projectId,
    },
    origin: "agent",
    adopted: false,
    shared: false,
    keep: null,
    stoppedBy: null,
    removeAfterMs: null,
    tags: [],
    startChecked: false,
    bindRoots: [],
    intermediates: [],
    updatedAtMs: session.nowMs,
    ...fields,
  });

  /** Client `codes.noli.*` labels are dropped; the proxy's say what made the resource. */
  const stampLabels = (session: Session, labels: unknown, extra: Record<string, string> = {}) => ({
    ...Object.fromEntries(
      Object.entries(record(labels)).filter(
        ([key, value]) => !NOLI_LABEL.test(key) && typeof value === "string",
      ),
    ),
    "codes.noli.environment": environmentId,
    "codes.noli.owner": "thread",
    "codes.noli.project": session.bound.projectId,
    "codes.noli.thread": session.bound.threadId,
    "codes.noli.origin": "agent",
    ...extra,
  });

  /**
   * The directories an owner's binds may come from (unresolved), with its project's rules: Noli's
   * own (the thread's worktree, the project root) and the ones the user granted.
   */
  const ownerRoots = Effect.fnUntraced(function* (owner: {
    readonly threadId: ThreadId | null;
    readonly projectId: ProjectId | null;
  }) {
    const thread = owner.threadId === null ? null : yield* threadRoots(owner.threadId);
    const projectId = owner.projectId ?? thread?.projectId ?? null;
    const project =
      projectId === null
        ? Option.none()
        : yield* projects.get(projectId).pipe(Effect.orElseSucceed(() => Option.none()));
    const resolved = projectId === null ? null : yield* policyFor(projectId);
    return {
      rules: resolved?.rules ?? DEFAULT_DOCKER_POLICY.rules,
      projectId,
      worktree: thread?.worktree ?? null,
      derived: [
        ...(thread?.roots ?? []),
        ...(Option.isSome(project) ? [project.value.workspaceRoot] : []),
      ],
      granted: resolved?.allowedBindRoots ?? [],
    };
  });

  const worktreeRoot = (path: string) =>
    windowsHost
      ? trustedWindowsWorktreeRoot(path, homes, windowsFiles)
      : trustedWorktreeRoot(path, homes);

  /**
   * Every worktree Noli made for the project's threads is inside it, not only this thread's.
   * Noli's own record, not git's: anything that can write `.git` could add a root there.
   */
  const projectWorktreeRoots = (projectId: ProjectId) =>
    projections
      .getThreadWorktreePaths({ project: { projectId, limit: PROJECT_WORKTREES_MAX } })
      .pipe(
        Effect.flatMap((rows) =>
          Effect.forEach(rows, (row) => Effect.promise(() => worktreeRoot(row.worktreePath)), {
            concurrency: 16,
          }),
        ),
        Effect.map((roots) => roots.filter((root): root is string => root !== null)),
        Effect.orElseSucceed((): ReadonlyArray<string> => []),
      );

  /** The policy context for an owner's containers, with each source and root resolved. */
  const contextFor = Effect.fnUntraced(function* (
    owner: { readonly threadId: ThreadId | null; readonly projectId: ProjectId | null },
    engineSocket: string,
    sources: ReadonlyArray<string>,
    extraRoots: ReadonlyArray<string> = [],
  ) {
    const { rules, projectId, worktree, derived, granted } = yield* ownerRoots(owner);
    const explicit = [...granted, ...extraRoots];
    const ownSocket = owner.threadId === null || windowsHost ? "" : socketPath(owner.threadId);
    // Resolve only the OS temp base for `ownSocket`, not `noli-<env>/d/<thread>.sock`, so a
    // symlink swapped in below it can't move `ownSocketPath`. Keep bind sources and host roots in
    // separate maps so macOS `/host_mnt` and `/socket_mnt` strip only from bind sources.
    const [sourcePaths, rootPaths, ownWorktree] = yield* Effect.promise(() =>
      Promise.all([
        resolveBindSources(sources),
        resolveHostPaths([...derived, ...explicit, ...(ownSocket === "" ? [] : [socketBaseDir])]),
        worktree === null ? null : worktreeRoot(worktree),
      ]),
    );
    const resolvedSourceOf = (path: string) => sourcePaths.get(path) ?? path;
    const resolvedRootOf = (path: string) => rootPaths.get(path) ?? path;
    // On Windows one Noli can't be sure of is no root.
    const isRoot = (path: string) => !windowsHost || rootPaths.has(path);
    const asWritten = (root: string, resolved: string) =>
      windowsHost
        ? DockerWindowsPaths.sameWindowsPath(NodePath.win32.normalize(root), resolved)
        : resolved === NodePath.resolve(root);
    // A symlink can carry a root onto `/` or home; only a granted root written as one stays one.
    const ownRoots = [
      ...(ownWorktree === null ? [] : [ownWorktree]),
      ...derived
        .filter(isRoot)
        .map(resolvedRootOf)
        .filter((root) => !isBroadRoot(root, homes)),
    ];
    const roots = [
      ...ownRoots,
      ...explicit
        .filter(isRoot)
        .filter((root) => {
          const resolved = resolvedRootOf(root);
          return !isBroadRoot(resolved, homes) || asWritten(root, resolved);
        })
        .map(resolvedRootOf),
    ];
    const ownSocketPath =
      ownSocket === ""
        ? ""
        : NodePath.join(resolvedRootOf(socketBaseDir), socketSubpath, NodePath.basename(ownSocket));
    const outside = sources.some((source) => {
      const resolved = resolvedSourceOf(source);
      if (ownSocketPath !== "" && resolved === ownSocketPath) return false;
      return !roots.some((root) => DockerPolicy.isWithin(root, resolved));
    });
    // Read only when a bind is not already inside: most creates bind nothing or the worktree.
    const worktrees = outside && projectId !== null ? yield* projectWorktreeRoots(projectId) : [];
    const sockets = yield* Effect.promise(() => engineSocketSet(engineSocket));
    const addresses = machineAddresses();
    return {
      rules,
      context: {
        rules,
        allowedRoots: [...new Set([...roots, ...worktrees])],
        ownRoots: [...new Set([...ownRoots, ...worktrees])],
        ownSocketPath,
        engineSockets: sockets,
        resolvedPaths: sourcePaths,
        reachable: addresses.reachable,
        windowsHost,
        darwinHost,
      } satisfies DockerPolicy.DockerPolicyContext,
      // Whether Docker Desktop on Windows takes `::1` is unproven, and one it refused would fail
      // every published port.
      ipv6Loopback: addresses.ipv6Loopback && !windowsHost,
    };
  });

  const policyContext = (session: Session, sources: ReadonlyArray<string>) =>
    contextFor(
      { threadId: session.bound.threadId, projectId: session.bound.projectId },
      session.engineSocket,
      sources,
    ).pipe(
      Effect.map((policy) => ({
        ...policy,
        context: { ...policy.context, windowsContainers: session.docker.windowsContainers },
      })),
    );

  /**
   * Bind sources a container's config names that now lead outside what it may mount: the
   * roots recorded at its create, the owner's worktree and project root, the project's allowed
   * roots, and the thread's own socket; never an engine socket. A check-only row (no owner) has
   * only its recorded roots.
   */
  const bindViolations = Effect.fnUntraced(function* (
    containerJson: Json,
    check: {
      readonly threadId: ThreadId | null;
      readonly projectId: ProjectId | null;
      readonly bindRoots: ReadonlyArray<string>;
    },
    engineSocket: string,
  ) {
    const sources = DockerPolicy.dockerContainerBindSources(containerJson, windowsHost);
    if (sources.length === 0) return [];
    const { context } = yield* contextFor(check, engineSocket, sources, check.bindRoots);
    return DockerPolicy.recheckBinds(sources, context);
  });

  const rowCheck = (row: DockerResources.DockerResourceRow) => ({
    threadId: row.owner.kind === "thread" ? row.owner.threadId : null,
    projectId: row.owner.projectId,
    bindRoots: row.bindRoots,
  });
  const accessCheck = (grant: DockerResources.DockerAccessRow) => ({
    threadId: grant.threadId,
    projectId: null,
    bindRoots: grant.bindRoots,
  });

  /** A thread's access row for a resource of yours while it still names it. */
  const accessIn = (
    access: DockerResources.DockerAccessRows,
    threadId: ThreadId,
    kind: DockerResources.DockerAccessKind,
    resolved: Pick<Resolved, "id" | "createdAtMs">,
  ) => {
    const grant = access.get(DockerResources.dockerRowKey(kind, resolved.id))?.get(threadId);
    if (grant === undefined) return undefined;
    if (kind === "volume" && grant.createdAtMs !== resolved.createdAtMs) return undefined;
    return grant;
  };
  const accessOf = (
    session: Standpoint,
    kind: DockerResources.DockerAccessKind,
    resolved: Pick<Resolved, "id" | "createdAtMs">,
  ) => accessIn(session.access, session.bound.threadId, kind, resolved);

  const isActiveAncestor = (
    lineage: DelegationLineage,
    owner: DockerResources.DockerRowOwner | null | undefined,
  ): boolean =>
    owner?.kind === "thread" && lineage.kind === "known" && lineage.active.has(owner.threadId);

  const REFUSAL_VERBS: Readonly<Record<string, string>> = {
    stopping: "stop",
    starting: "start",
    restarting: "restart",
    removing: "remove",
    renaming: "rename",
    updating: "update",
    pausing: "pause",
    unpausing: "unpause",
    resizing: "resize",
    attaching: "attach to",
    "attaching to": "attach to",
    "waiting on": "wait on",
    killing: "kill",
    "copying files into": "copy files into",
    "copying files from": "copy files from",
    "running a command in": "run a command in",
    exporting: "export",
  };
  const refusalVerb = (operation: string) => REFUSAL_VERBS[operation] ?? operation;

  const ancestorWriteRefusal = (resource: string, operation: string, composeHint = false) =>
    `Noli: ${resource} belongs to an ancestor thread; delegated threads can inspect and use it while the delegation is active, but cannot ${refusalVerb(operation)} it.${composeHint ? " To run a separate stack, pass a different Compose project name (-p)." : ""}`;

  const expiredAncestorRefusal = (containerName: string, expired: ReadonlyArray<string>) =>
    `Noli: container ${containerName} uses ${listText(expired)} from an ancestor thread whose delegation is no longer active.`;

  const disallowedAncestorContainerRefs = (body: Json): ReadonlySet<string> => {
    const host = record(body.HostConfig);
    const disallowed = new Set<string>();
    for (const field of ["PidMode", "IpcMode", "UsernsMode", "UTSMode", "CgroupnsMode"] as const) {
      const value = text(host[field]);
      if (value.startsWith("container:")) disallowed.add(value.slice("container:".length));
    }
    for (const from of Array.isArray(host.VolumesFrom) ? host.VolumesFrom.map(text) : []) {
      const ref = from.split(":")[0] ?? "";
      if (ref !== "") disallowed.add(ref);
    }
    return disallowed;
  };

  type Standing =
    | { readonly kind: "own"; readonly row: DockerResources.DockerResourceRow }
    | { readonly kind: "ancestor"; readonly row: DockerResources.DockerResourceRow }
    | { readonly kind: "access"; readonly grant: DockerResources.DockerAccessRow }
    | { readonly kind: "yours" }
    | { readonly kind: "other"; readonly owner: DockerResources.DockerRowOwner | null };

  /** What the thread may do with a resource: its own, an active ancestor's, yours (with or without access), or another's. */
  const standingOf = (
    session: Standpoint,
    kind: "container" | "volume" | "network",
    resolved: Pick<Resolved, "id" | "createdAtMs"> & { readonly name?: string },
  ): Standing => {
    // A volume helper or Noli Container runtime resource is Noli's: refused outright (F7).
    if (kind === "container" && session.helpers.ids.has(resolved.id)) {
      return { kind: "other", owner: null };
    }
    if (
      (kind === "container" || kind === "volume") &&
      isRuntimeResource(session.engineId, kind, resolved.id, resolved.name ?? "")
    ) {
      return { kind: "other", owner: null };
    }
    const row = ownerOf(session, kind, resolved);
    if (row !== null) {
      if (inScope(session, row.owner)) return { kind: "own", row };
      if (isActiveAncestor(session.lineage, row.owner)) return { kind: "ancestor", row };
      return { kind: "other", owner: row.owner };
    }
    const grant = accessOf(session, kind, resolved);
    return grant === undefined ? { kind: "yours" } : { kind: "access", grant };
  };

  interface AccessTarget {
    readonly kind: DockerResources.DockerAccessKind;
    readonly id: string;
    readonly name: string;
    readonly createdAtMs: number;
    readonly compose?: string;
  }

  const composeLabel = (json: Json) =>
    text(record(json.Labels ?? record(json.Config).Labels)[COMPOSE_PROJECT_LABEL]);
  const targetOf = (kind: DockerResources.DockerAccessKind, resolved: Resolved): AccessTarget => {
    const compose = composeLabel(resolved.json);
    return {
      kind,
      id: resolved.id,
      name: resolved.name,
      createdAtMs: resolved.createdAtMs,
      ...(compose === "" ? {} : { compose }),
    };
  };
  const entryTarget = (entry: DockerInventory.DockerEntry): AccessTarget => ({
    kind: entry.kind as DockerResources.DockerAccessKind,
    id: entry.id,
    name: entry.name,
    createdAtMs: entry.createdAtMs,
    ...(entry.composeProject === undefined ? {} : { compose: entry.composeProject }),
  });

  /** A container in the inventory by ID, ID prefix or name. */
  const containerEntry = (view: DockerInventory.DockerInventoryView, ref: string) => {
    const exact = view.entries.get(DockerInventory.dockerEntryKey("container", ref));
    if (exact !== undefined) return exact;
    const name = ref.replace(/^\//, "");
    for (const entry of view.entries.values()) {
      if (entry.kind === "container" && (entry.name === name || entry.id.startsWith(ref))) {
        return entry;
      }
    }
    return undefined;
  };

  /** A network in the inventory by exact ID or name (ID prefixes fall through to Docker lookup). */
  const networkEntry = (view: DockerInventory.DockerInventoryView, ref: string) => {
    const exact = view.entries.get(DockerInventory.dockerEntryKey("network", ref));
    if (exact !== undefined) return exact;
    for (const entry of view.entries.values()) {
      if (entry.kind === "network" && entry.name === ref) return entry;
    }
    return undefined;
  };

  interface OwnedDependency {
    readonly kind: DockerResources.DockerAccessKind;
    readonly id: string;
    readonly name: string;
    readonly row: DockerResources.DockerResourceRow;
  }

  interface ContainerDependencies {
    readonly yours: ReadonlyArray<AccessTarget>;
    readonly owned: ReadonlyArray<OwnedDependency>;
    readonly containers: ReadonlyArray<Resolved>;
    readonly volumes: ReadonlyArray<Resolved>;
  }

  /** Resolves a network reference (including name-only entries before first start) to a live ID. */
  const resolveNetworkRef = Effect.fnUntraced(function* (
    ctx: Pick<Standpoint, "docker" | "view">,
    network: { readonly id: string; readonly name: string },
    strict: boolean,
  ) {
    if (network.id !== "") {
      const entry = ctx.view.entries.get(DockerInventory.dockerEntryKey("network", network.id));
      if (entry !== undefined) {
        return {
          id: entry.id,
          name: entry.name,
          createdAtMs: entry.createdAtMs,
          ...(entry.composeProject === undefined ? {} : { compose: entry.composeProject }),
        } as const;
      }
      return {
        id: network.id,
        name: network.name || network.id,
        createdAtMs: 0,
      } as const;
    }
    if (network.name === "") return null;
    const entry = networkEntry(ctx.view, network.name);
    if (entry !== undefined) {
      if (entry.builtIn === true || DockerPolicy.isBuiltInNetwork(entry.name, "")) return null;
      return {
        id: entry.id,
        name: entry.name,
        createdAtMs: entry.createdAtMs,
        ...(entry.composeProject === undefined ? {} : { compose: entry.composeProject }),
      } as const;
    }
    const found = strict
      ? yield* lookup(ctx, "network", network.name)
      : yield* resolve(ctx, "network", network.name).pipe(Effect.orElseSucceed(() => null));
    if (found === null || isBuiltIn(found)) return null;
    const compose = composeLabel(found.json);
    return {
      id: found.id,
      name: found.name,
      createdAtMs: found.createdAtMs,
      ...(compose === "" ? {} : { compose }),
    } as const;
  });

  /**
   * Walks a container's direct and transitive dependencies (volumes, networks including name-only
   * entries, and referenced owned containers), bounded and cycle-guarded.
   */
  const inspectContainerDependencies = Effect.fnUntraced(function* (
    ctx: Pick<Standpoint, "docker" | "rows" | "view">,
    rootJson: Json,
    options: {
      readonly rootId?: string | undefined;
      readonly strict: boolean;
      readonly collectVolumes: boolean;
    },
  ) {
    const yours: Array<AccessTarget> = [];
    const owned: Array<OwnedDependency> = [];
    const containers: Array<Resolved> = [];
    const volumes: Array<Resolved> = [];
    const seenYours = new Set<string>();
    const seenOwned = new Set<string>();
    const seenVolumes = new Set<string>();
    const visitedContainers = new Set<string>();
    if (options.rootId !== undefined && options.rootId !== "") {
      visitedContainers.add(options.rootId);
    }

    const addYours = (target: AccessTarget) => {
      const key = `${target.kind}:${target.id}`;
      if (!seenYours.has(key)) {
        seenYours.add(key);
        yours.push(target);
      }
    };
    const addOwned = (dep: OwnedDependency) => {
      const key = `${dep.kind}:${dep.id}`;
      if (!seenOwned.has(key)) {
        seenOwned.add(key);
        owned.push(dep);
      }
    };

    const queue: Array<Json> = [rootJson];
    while (queue.length > 0) {
      const current = queue.shift()!;
      const uses = dockerContainerUses(current);

      for (const name of uses.volumes) {
        if (seenVolumes.has(name)) continue;
        seenVolumes.add(name);
        const entry = ctx.view.entries.get(DockerInventory.dockerEntryKey("volume", name));
        if (entry !== undefined && !options.collectVolumes) {
          const row = ctx.rows.get(DockerResources.dockerRowKey("volume", name));
          if (row !== undefined && row.createdAtMs === entry.createdAtMs) {
            addOwned({ kind: "volume", id: name, name, row });
          } else {
            addYours(entryTarget(entry));
          }
          continue;
        }
        const found = options.strict
          ? yield* lookup(ctx, "volume", name)
          : yield* resolve(ctx, "volume", name).pipe(Effect.orElseSucceed(() => null));
        if (found === null) continue;
        if (options.collectVolumes) volumes.push(found);
        const row = ctx.rows.get(DockerResources.dockerRowKey("volume", found.id));
        if (row !== undefined && row.createdAtMs === found.createdAtMs) {
          addOwned({ kind: "volume", id: found.id, name: found.name, row });
        } else {
          addYours(targetOf("volume", found));
        }
      }

      for (const network of uses.networks) {
        const resolved = yield* resolveNetworkRef(ctx, network, options.strict);
        if (resolved === null) continue;
        const row = ctx.rows.get(DockerResources.dockerRowKey("network", resolved.id));
        if (row !== undefined) {
          addOwned({ kind: "network", id: resolved.id, name: resolved.name, row });
        } else {
          addYours({ kind: "network", ...resolved });
        }
      }

      for (const ref of uses.containers) {
        const found = options.strict
          ? yield* lookup(ctx, "container", ref)
          : yield* resolve(ctx, "container", ref).pipe(Effect.orElseSucceed(() => null));
        if (found === null) continue;
        const row = ctx.rows.get(DockerResources.dockerRowKey("container", found.id));
        if (row !== undefined) {
          addOwned({ kind: "container", id: found.id, name: found.name, row });
          if (!visitedContainers.has(found.id)) {
            if (visitedContainers.size >= CONTAINER_DEP_MAX) {
              if (options.strict) {
                return yield* new DockerLookupFailed({
                  kind: "container",
                  ref,
                  status: 400,
                  detail: "container dependency chain exceeds limit",
                });
              }
              continue;
            }
            visitedContainers.add(found.id);
            containers.push(found);
            queue.push(found.json);
          }
        } else {
          addYours(targetOf("container", found));
        }
      }
    }

    return { yours, owned, containers, volumes } satisfies ContainerDependencies;
  });

  /** What a container uses, as `kind:id` keys (resolving name-only networks to live IDs). */
  const resolveUsesOf = Effect.fnUntraced(function* (
    ctx: Pick<Standpoint, "docker" | "view">,
    json: Json,
  ) {
    const uses = dockerContainerUses(json);
    const keys = new Set<string>(uses.volumes.map((name) => `volume:${name}`));
    for (const network of uses.networks) {
      const resolved = yield* resolveNetworkRef(ctx, network, false);
      if (resolved !== null) keys.add(`network:${resolved.id}`);
    }
    for (const ref of uses.containers) {
      const entry = containerEntry(ctx.view, ref);
      if (entry !== undefined) {
        keys.add(`container:${entry.id}`);
      } else {
        const found = yield* resolve(ctx, "container", ref).pipe(Effect.orElseSucceed(() => null));
        if (found !== null) keys.add(`container:${found.id}`);
      }
    }
    return keys as ReadonlySet<string>;
  });

  /**
   * Checks whether an `own` container's dependencies include a resource owned by an inactive
   * ancestor thread (never skipping `dep.row.adopted`), or any foreign thread when lineage is
   * unavailable. Callers exempt `adopted === true` on the subject `own` container only.
   */
  const expiredAncestorOwnedUsed = (
    lineage: DelegationLineage,
    subjectThreadId: ThreadId,
    deps: Pick<ContainerDependencies, "owned">,
  ):
    | { readonly kind: "ok" }
    | { readonly kind: "unavailable" }
    | { readonly kind: "expired"; readonly resources: ReadonlyArray<string> } => {
    const foreign = deps.owned.filter(
      (dep) => dep.row.owner.kind === "thread" && dep.row.owner.threadId !== subjectThreadId,
    );
    if (foreign.length === 0) return { kind: "ok" };
    if (lineage.kind === "unavailable") return { kind: "unavailable" };
    if (lineage.kind === "none") return { kind: "ok" };
    const expired = foreign
      .filter(
        (dep) => dep.row.owner.kind === "thread" && lineage.inactive.has(dep.row.owner.threadId),
      )
      .map((dep) => `${dep.kind} ${dep.name}`);
    return expired.length > 0 ? { kind: "expired", resources: expired } : { kind: "ok" };
  };

  /**
   * For an `ancestor` container, every transitive owned dependency must also be in scope or belong
   * to an active ancestor (catches expired grandparents and unrelated threads).
   */
  const ancestorForeignDepsRefusal = (
    session: Standpoint,
    containerName: string,
    deps: Pick<ContainerDependencies, "owned">,
  ): string | null => {
    const disallowed = deps.owned.filter(
      (dep) =>
        !inScope(session, dep.row.owner) && !isActiveAncestor(session.lineage, dep.row.owner),
    );
    if (disallowed.length === 0) return null;
    if (session.lineage.kind === "unavailable") return LINEAGE_UNAVAILABLE;
    if (session.lineage.kind === "known") {
      const inactive = session.lineage.inactive;
      const expired = disallowed
        .filter((dep) => dep.row.owner.kind === "thread" && inactive.has(dep.row.owner.threadId))
        .map((dep) => `${dep.kind} ${dep.name}`);
      if (expired.length > 0) return expiredAncestorRefusal(containerName, expired);
    }
    const first = disallowed[0]!;
    return notOwned(`${first.kind} ${first.name}`, first.row.owner);
  };

  /**
   * Evaluates an ancestor container, every transitively referenced owned container, and every
   * mounted existing named volume under the child thread's own DockerPolicy.
   */
  const evaluateExistingContainerTree = Effect.fnUntraced(function* (
    session: Session,
    container: Resolved,
    deps: Pick<ContainerDependencies, "containers" | "volumes">,
  ) {
    const allContainers = [container, ...deps.containers];
    const sources = allContainers.flatMap((item) =>
      DockerPolicy.dockerContainerBindSources(item.json, windowsHost),
    );
    const { rules, context } = yield* policyContext(session, sources);
    const verdicts: Array<DockerPolicy.DockerPolicyVerdict> = [
      ...allContainers.map((item) => DockerPolicy.evaluateExistingContainer(item.json, context)),
      ...deps.volumes.map((volume) => DockerPolicy.evaluateExistingVolume(volume.json, rules)),
    ];
    return DockerPolicy.combinePolicyVerdicts(verdicts);
  });

  /** Docker may start it on its own and something in it must be checked on every start. */
  const ownStartChecked = Effect.fnUntraced(function* (
    ctx: Pick<Standpoint, "docker" | "rows" | "view">,
    json: Json,
    subjectId?: string,
    subjectThreadId?: ThreadId | null,
  ) {
    const facts = DockerPolicy.dockerCreateFacts(
      { HostConfig: record(json.HostConfig) },
      windowsHost,
    );
    if (!facts.restarts) return false;
    if (DockerPolicy.dockerContainerBindSources(json, windowsHost).length > 0) return true;
    return yield* inspectContainerDependencies(ctx, json, {
      rootId: subjectId,
      strict: true,
      collectVolumes: false,
    }).pipe(
      Effect.map(
        (deps) =>
          deps.yours.length > 0 ||
          deps.owned.some(
            (dep) =>
              dep.row.owner.kind === "thread" &&
              (subjectThreadId === undefined ||
                subjectThreadId === null ||
                dep.row.owner.threadId !== subjectThreadId),
          ),
      ),
      // Post-response callers cannot abort or fail: default to true so recheckStart still runs.
      Effect.catchTags({ DockerLookupFailed: () => Effect.succeed(true) }),
      Effect.orElseSucceed(() => true),
    );
  });
  /** A rebuilt service is yours: only its bind mounts are checked, as on a check-only row. */
  const replacementStartChecked = (json: Json) =>
    DockerPolicy.dockerCreateFacts({ HostConfig: record(json.HostConfig) }, windowsHost).restarts &&
    DockerPolicy.dockerContainerBindSources(json, windowsHost).length > 0;

  /** What each item's config breaks under the owner's policy, read from Docker now. */
  const describeBreaks = Effect.fnUntraced(function* (
    owner: { readonly threadId: ThreadId | null; readonly projectId: ProjectId | null },
    docker: DockerEngine.DockerConnection,
    engineSocket: string,
    items: ReadonlyArray<{
      readonly kind: DockerResourceKind;
      readonly id: string;
      readonly name: string;
    }>,
  ) {
    const described: Array<DockerPolicyBreaks> = [];
    for (const item of items) {
      let breaks: ReadonlyArray<string> = [];
      if (item.kind === "container" || item.kind === "volume") {
        const answer = yield* docker.send(
          `inspect ${item.kind}`,
          "GET",
          INSPECT_PATHS[item.kind](item.id),
        );
        const json = record(answer.body);
        if (answer.status === 200 && item.kind === "container") {
          const sources = DockerPolicy.dockerContainerBindSources(json, windowsHost);
          const { context } = yield* contextFor(owner, engineSocket, sources);
          breaks = DockerPolicy.dockerContainerBreaks(json, {
            ...context,
            windowsContainers: docker.windowsContainers,
          });
        } else if (answer.status === 200) {
          breaks = DockerPolicy.dockerVolumeBreaks(json, (yield* ownerRoots(owner)).rules);
        }
      }
      described.push({ kind: item.kind, id: item.id, name: item.name, breaks });
    }
    return described;
  });

  /** The thread's access row on a resource, by ID alone (lists and events carry no identity). */
  const accessRowOf = (session: Session, kind: DockerResources.DockerAccessKind, id: string) =>
    session.access.get(DockerResources.dockerRowKey(kind, id))?.get(session.bound.threadId);

  const reduceList = (session: Session, kind: "container" | "volume" | "network", body: Buffer) => {
    const parsed = parseJson(body);
    // IDs aren't secret, and compose finds its stacks by label: a hidden item keeps both, so
    // `compose down` or `stats` acts on it by ID, and the proxy asks or refuses there.
    const composeLabels = (json: Json) => ({
      Labels: Object.fromEntries(
        Object.entries(record(json.Labels)).filter(([key]) =>
          key.startsWith("com.docker.compose."),
        ),
      ),
    });
    const reduce = (item: unknown) => {
      const json = record(item);
      if (kind === "container") {
        const owner = rowOf(session, "container", text(json.Id))?.owner;
        if (inScope(session, owner) || isActiveAncestor(session.lineage, owner)) return item;
        if (accessRowOf(session, "container", text(json.Id)) !== undefined) return item;
        return {
          Id: json.Id,
          Names: json.Names,
          Image: json.Image,
          State: json.State,
          Status: json.Status,
          Ports: json.Ports,
          ...composeLabels(json),
        };
      }
      if (kind === "network") {
        if (DockerPolicy.isBuiltInNetwork(text(json.Name), text(json.Driver))) return item;
        const owner = rowOf(session, "network", text(json.Id))?.owner;
        return inScope(session, owner) ||
          isActiveAncestor(session.lineage, owner) ||
          accessRowOf(session, "network", text(json.Id)) !== undefined
          ? item
          : { Name: json.Name, Id: json.Id, ...composeLabels(json) };
      }
      const identity = { id: text(json.Name), createdAtMs: timeMs(json.CreatedAt) };
      const row = rowOf(session, "volume", identity.id);
      return (row !== undefined &&
        row.createdAtMs === identity.createdAtMs &&
        (inScope(session, row.owner) || isActiveAncestor(session.lineage, row.owner))) ||
        (row === undefined && accessOf(session, "volume", identity) !== undefined)
        ? item
        : { Name: json.Name, ...composeLabels(json) };
    };
    if (kind === "volume") {
      const list = record(parsed);
      return Buffer.from(
        toJsonText({
          ...list,
          Volumes: Array.isArray(list.Volumes)
            ? list.Volumes.filter(
                (item) => !isRuntimeResource(session.engineId, "volume", text(record(item).Name)),
              ).map(reduce)
            : list.Volumes,
        }),
      );
    }
    const shown = (item: unknown) => {
      if (kind !== "container") return true;
      if (DockerResources.isDockerHelperContainer(session.helpers, item)) return false;
      const json = record(item);
      const name = (Array.isArray(json.Names) ? text(json.Names[0]) : text(json.Name)).replace(
        /^\//,
        "",
      );
      return !isRuntimeResource(session.engineId, "container", text(json.Id), name);
    };
    return Buffer.from(
      toJsonText(Array.isArray(parsed) ? parsed.filter(shown).map(reduce) : parsed),
    );
  };

  const ownImageNamed = (session: Session, name: string) => {
    for (const row of session.rows.values()) {
      if (row.kind === "image" && row.tags.includes(name) && inScope(session, row.owner)) {
        return true;
      }
    }
    return false;
  };

  /** Events of the thread's scope and active ancestors; a container's labels count while its row lands. */
  const eventInScope = (session: Session, line: string) => {
    const event = record(parseJson(Buffer.from(line)));
    const actor = record(event.Actor);
    const id = text(actor.ID);
    const attributes = record(actor.Attributes);
    const visibleOwner = (owner: DockerResources.DockerRowOwner | null | undefined) =>
      inScope(session, owner) || isActiveAncestor(session.lineage, owner);
    const containerInScope = (containerId: string) =>
      visibleOwner(rowOf(session, "container", containerId)?.owner) ||
      accessRowOf(session, "container", containerId) !== undefined;
    const labelThread = text(attributes["codes.noli.thread"]);
    switch (text(event.Type)) {
      case "container":
        if (isRuntimeResource(session.engineId, "container", id, text(attributes.name))) {
          return false;
        }
        return (
          containerInScope(id) ||
          (attributes["codes.noli.environment"] === environmentId &&
            labelThread !== "" &&
            (labelThread === session.bound.threadId ||
              (session.lineage.kind === "known" &&
                session.lineage.active.has(labelThread as ThreadId))))
        );
      case "network":
        return (
          visibleOwner(rowOf(session, "network", id)?.owner) ||
          accessRowOf(session, "network", id) !== undefined ||
          (DockerPolicy.isBuiltInNetwork(text(attributes.name), text(attributes.type)) &&
            containerInScope(text(attributes.container)))
        );
      case "volume":
        if (isRuntimeResource(session.engineId, "volume", id, text(attributes.name))) {
          return false;
        }
        return (
          visibleOwner(rowOf(session, "volume", id)?.owner) ||
          accessRowOf(session, "volume", id) !== undefined ||
          containerInScope(text(attributes.container))
        );
      case "image":
        return (
          visibleOwner(rowOf(session, "image", id)?.owner) ||
          ownImageNamed(session, tagName(text(attributes.name) || id) ?? "")
        );
      default:
        return false;
    }
  };

  /**
   * Volumes it names that exist outside the scope refuse it; missing ones Noli creates first. The
   * nonce tells a volume this request made from one Docker already had under that name.
   */
  const createVolumeWithNonce = Effect.fnUntraced(function* (
    session: Session,
    body: Json,
    nonce: string,
  ) {
    const answer = yield* session.docker.send("create volume", "POST", "/volumes/create", {
      ...body,
      Labels: stampLabels(session, body.Labels, { [NONCE_LABEL]: nonce }),
    });
    const json = record(answer.body);
    // Docker silently returns an existing volume of that name; only one it made carries the nonce.
    const existing = answer.status === 201 && record(json.Labels)[NONCE_LABEL] !== nonce;
    if (answer.status === 201 && !existing) {
      yield* writeRow(
        newRow(session, "volume", text(json.Name), { createdAtMs: timeMs(json.CreatedAt) }),
      );
    }
    return { answer, existing };
  });

  /**
   * One volume a failed create may have made: removed, and its row with it, only while it still
   * carries the request's nonce and, when Docker's answer said, the time it was made then. Answers
   * why it stayed when that is a failure, null otherwise.
   */
  const removeMadeVolume = Effect.fnUntraced(function* (
    session: Session,
    nonce: string,
    name: string,
    madeAt: string | undefined,
  ) {
    const now = yield* session.docker.send("inspect volume", "GET", INSPECT_PATHS.volume(name));
    if (now.status === 404) return null;
    if (now.status !== 200) return { volume: name, inspected: now.status };
    const json = record(now.body);
    if (record(json.Labels)[NONCE_LABEL] !== nonce) return null;
    if (madeAt !== undefined && text(json.CreatedAt) !== madeAt) return null;
    // Docker has no conditional delete, so a volume made under this name after the check above
    // would go too. Accepted: the window is one round trip, and Docker's own prune has it as well.
    const answer = yield* session.docker.send(
      "remove volume",
      "DELETE",
      INSPECT_PATHS.volume(name),
    );
    if (answer.status === 404) return null;
    if (answer.status !== 204) return { volume: name, removed: answer.status };
    yield* resources.remove(session.engineId, [
      { kind: "volume", dockerId: name, createdAtMs: timeMs(json.CreatedAt) },
    ]);
    return null;
  });

  /**
   * A failed container create's volumes: each name it set out to make (one whose answer was lost
   * included), removed on its own. Never fails, so the client gets Docker's error or Noli's
   * refusal; what stays is logged once.
   */
  const removeMadeVolumes = Effect.fn("DockerProxy.removeMadeVolumes")(
    function* (
      session: Session,
      nonce: string,
      names: ReadonlyArray<string>,
      /** Each volume Docker answered it made, by name, with the `CreatedAt` it gave. */
      made: ReadonlyMap<string, string>,
    ) {
      const failures: Array<unknown> = [];
      for (const name of new Set(names)) {
        const failure = yield* removeMadeVolume(session, nonce, name, made.get(name)).pipe(
          Effect.catchCause((cause) =>
            Effect.succeed({ volume: name, cause: Cause.pretty(cause) }),
          ),
        );
        if (failure !== null) failures.push(failure);
      }
      if (failures.length > 0) {
        yield* Effect.logWarning("Could not remove every volume a failed Docker create made.", {
          failures,
        });
      }
    },
    Effect.catchCause((cause) =>
      Effect.logWarning("Could not remove a failed Docker create's volumes.", cause),
    ),
  );

  /**
   * The built-in networks among `refs` (names or IDs a create or build joins), each as its name:
   * by ID they would pass the rules' checks for the built-in modes unseen.
   */
  const builtInNetworkNames = Effect.fnUntraced(function* (
    session: Session,
    refs: ReadonlyArray<string>,
  ) {
    const names = new Map<string, string>();
    for (const ref of refs) {
      const found = yield* lookup(session, "network", ref);
      if (found !== null && isBuiltIn(found)) names.set(ref, found.name);
    }
    return names;
  });

  /**
   * A create that rebuilds a container of yours the thread has access to, one for one: compose's
   * recreate (`<12 hex digits of the original's ID>_<name>` while the original runs), or the next
   * create of a name the thread renamed or removed. Null for any other create.
   */
  const replacementFor = Effect.fnUntraced(function* (session: Session, name: string) {
    if (name === "") return null;
    // One-shot: the create that succeeds uses it up (a create that 404s for a missing image is
    // tried again by the CLI once it has pulled).
    const slot = session.bound.slots.get(slotKey(session.engineId, name));
    if (slot !== undefined) return slot;
    const parsed = dockerReplacementName(name);
    if (parsed === null) return null;
    const original = yield* resolve(session, "container", parsed.original);
    if (original === null || !original.id.startsWith(parsed.idPrefix)) return null;
    if (accessOf(session, "container", original) === undefined) return null;
    if (hasReplacement(session, original.id)) return null;
    return {
      engineId: session.engineId,
      originalId: original.id,
      uses: yield* resolveUsesOf(session, original.json),
    } as const;
  });

  /** The thread already rebuilt this container: an original has one replacement at a time. */
  const hasReplacement = (session: Session, originalId: string) => {
    for (const grants of session.access.values()) {
      if (grants.get(session.bound.threadId)?.replacementOf === originalId) return true;
    }
    for (const slot of session.bound.slots.values()) {
      if (slot.engineId === session.engineId && slot.originalId === originalId) return true;
    }
    return false;
  };

  /** Access to `use` (`<kind>:<id>`) was revoked after the thread's `count`-th revoke. */
  const revokedAfter = (session: Session, use: string, count: number) =>
    (session.bound.revoked.at.get(slotKey(session.engineId, use)) ?? 0) > count;

  /** Something a rebuild rests on, its original or what that used, was revoked since `count`. */
  const replacementRevoked = (session: Session, slot: ReplacementSlot, count: number) =>
    revokedAfter(session, `container:${slot.originalId}`, count) ||
    [...slot.uses].some((use) => revokedAfter(session, use, count));

  /** Under the thread's bookkeeping lock; never wrap I/O in it. */
  const bookkept = <A, E, R>(session: Session, effect: Effect.Effect<A, E, R>) =>
    session.bound.bookkeeping.withPermit(effect);

  /**
   * The revoke count once a container of yours is resolved, read with its grant: null when the
   * access it was resolved by has ended since.
   */
  const revokesWithAccess = (
    session: Session,
    own: { readonly found: Resolved; readonly standing: Standing },
  ) =>
    bookkept(
      session,
      Effect.sync(() =>
        own.standing.kind === "access" &&
        accessRowOf(session, "container", own.found.id) === undefined
          ? null
          : session.bound.revoked.count,
      ),
    );

  const accessEnded = (container: Resolved) =>
    `Noli: access to container ${container.name} ended while this was checked.`;

  /**
   * The thread renamed or removed a container of yours it has access to: the next create of that
   * name rebuilds it, unless it already has a replacement or this is compose's final rename.
   */
  const openSlot = Effect.fnUntraced(function* (
    session: Session,
    container: Resolved,
    grant: DockerResources.DockerAccessRow,
    renamedTo: string | null,
    /** The thread's revoke count read with the grant: what was revoked since stays out. */
    revokes: number,
  ) {
    // Resolve network names outside the bookkeeping semaphore so no lock is held across I/O.
    const uses = yield* resolveUsesOf(session, container.json);
    yield* bookkept(
      session,
      Effect.sync(() => {
        // Removed, its grant can leave the mirror with the container; only a revoke shuts the slot.
        const live = accessRowOf(session, "container", container.id);
        if (live === undefined && renamedTo !== null) return;
        openSlotNow(session, container, live ?? grant, renamedTo, revokes, uses);
      }),
    );
  });

  const openSlotNow = (
    session: Session,
    container: Resolved,
    grant: DockerResources.DockerAccessRow,
    renamedTo: string | null,
    revokes: number,
    uses: ReadonlySet<string>,
  ) => {
    if (revokedAfter(session, `container:${container.id}`, revokes)) return;
    if (
      renamedTo !== null &&
      grant.replacementOf !== null &&
      dockerReplacementName(container.name)?.original === renamedTo
    ) {
      return;
    }
    if (hasReplacement(session, container.id)) return;
    session.bound.slots.set(slotKey(session.engineId, container.name), {
      engineId: session.engineId,
      originalId: container.id,
      // A use revoked since isn't the rebuild's to reuse: it asks for that one again.
      uses: new Set([...uses].filter((use) => !revokedAfter(session, use, revokes))),
    });
  };

  const containerCreate = Effect.fnUntraced(function* (
    session: Session,
    conn: ProxyConnection,
    request: Request,
  ) {
    const name = request.query.get("name") ?? "";
    if (name !== "" && isRuntimeResource(session.engineId, "container", name, name)) {
      return yield* refuse(conn, request, notOwned(`container ${name}`, null));
    }
    // Before anything is read: a revoke from here on can't leave a rebuild standing on it, and a
    // create that began as a rebuild stays one or is refused.
    const start = yield* bookkept(
      session,
      Effect.sync(() => ({
        revokes: session.bound.revoked.count,
        slot: session.bound.slots.get(slotKey(session.engineId, name)) ?? null,
      })),
    );
    const revokes = start.revokes;
    const read = yield* readJson(conn, request, DockerPolicy.DOCKER_BODY_KEYS.containerCreate);
    if ("refused" in read) return read.refused;
    const builtIn = yield* builtInNetworkNames(session, DockerPolicy.dockerNetworkRefs(read.body));
    const body = record(DockerPolicy.dockerNetworksByName(read.body, builtIn));
    const facts = DockerPolicy.dockerCreateFacts(body, windowsHost);
    const label = name === "" ? `a container from ${text(body.Image)}` : `container ${name}`;
    let ipv6Loopback = false;
    let checkedPaths: ReadonlyMap<string, string> = new Map();
    const evaluate = policyContext(session, facts.binds).pipe(
      Effect.map((policy) => {
        ipv6Loopback = policy.ipv6Loopback;
        checkedPaths = policy.context.resolvedPaths;
        return DockerPolicy.evaluateContainerCreate(body, policy.context);
      }),
    );
    let current = session;
    const settled = yield* settle(
      current,
      conn,
      request,
      evaluate,
      `creating ${label}`,
      label,
      toJsonText(body),
    );
    if ("refused" in settled) return settled.refused;
    if (settled.waited) current = yield* refreshStandpoint(current);
    if (name !== "" && isRuntimeResource(current.engineId, "container", name, name)) {
      return yield* refuse(conn, request, notOwned(`container ${name}`, null));
    }
    let verdict = settled.verdict;
    const rebuildChanged = `Noli: access to what ${label} rebuilds changed while it was checked; run it again.`;
    /** A rebuild stays one of the same original, with nothing it rests on revoked since. */
    const rebuildStands = (was: ReplacementSlot | null, now: ReplacementSlot | null) =>
      now === null
        ? was === null
        : (was === null || now.originalId === was.originalId) &&
          !replacementRevoked(current, now, revokes);
    let replacing = yield* replacementFor(current, name);
    if (!rebuildStands(start.slot, replacing)) return yield* refuse(conn, request, rebuildChanged);
    const disallowedAncestor = disallowedAncestorContainerRefs(body);

    type AncestorTarget =
      | {
          readonly kind: "container";
          readonly found: Resolved;
          readonly deps: ContainerDependencies;
        }
      | { readonly kind: "volume"; readonly found: Resolved };

    // What it names must be in scope or an active ancestor's (with allowlisted container modes);
    // yours it may use once you give access, and a rebuilt service may use what its original used.
    const named = Effect.fnUntraced(function* (ctx: Session) {
      const askedByKey = new Map<string, AccessTarget>();
      const missing: Array<string> = [];
      const ancestorTargets: Array<AncestorTarget> = [];
      const addAsked = (target: AccessTarget) => {
        const key = `${target.kind}:${target.id}`;
        if (!askedByKey.has(key)) askedByKey.set(key, target);
      };
      // A missing one gets the proxy's 404: a name passed on could name something new by then.
      for (const ref of facts.containers) {
        const found = yield* lookup(ctx, "container", ref);
        if (found === null) return { notFound: `No such container: ${ref}` } as const;
        if (replacing?.uses.has(`container:${found.id}`) === true) continue;
        const standing = standingOf(ctx, "container", found);
        switch (standing.kind) {
          case "other":
            return { refusal: notOwned(`container ${found.name}`, standing.owner) } as const;
          case "yours":
            addAsked(targetOf("container", found));
            break;
          case "access":
            break;
          case "own": {
            // A newly created container is never exempted even if it references an adopted own container.
            const deps = yield* inspectContainerDependencies(ctx, found.json, {
              rootId: found.id,
              strict: true,
              collectVolumes: false,
            });
            const expired = expiredAncestorOwnedUsed(ctx.lineage, ctx.bound.threadId, deps);
            if (expired.kind === "unavailable") return { refusal: LINEAGE_UNAVAILABLE } as const;
            if (expired.kind === "expired") {
              return { refusal: expiredAncestorRefusal(found.name, expired.resources) } as const;
            }
            for (const target of deps.yours) {
              if (accessOf(ctx, target.kind, target) === undefined) addAsked(target);
            }
            break;
          }
          case "ancestor": {
            if (disallowedAncestor.has(ref)) {
              return {
                refusal: ancestorWriteRefusal(
                  `container ${found.name}`,
                  "share namespaces or VolumesFrom with",
                ),
              } as const;
            }
            const deps = yield* inspectContainerDependencies(ctx, found.json, {
              rootId: found.id,
              strict: true,
              collectVolumes: true,
            });
            const foreignRefusal = ancestorForeignDepsRefusal(ctx, found.name, deps);
            if (foreignRefusal !== null) return { refusal: foreignRefusal } as const;
            for (const target of deps.yours) {
              if (accessOf(ctx, target.kind, target) === undefined) addAsked(target);
            }
            ancestorTargets.push({ kind: "container", found, deps });
            break;
          }
        }
      }
      for (const ref of facts.networks) {
        const found = yield* lookup(ctx, "network", ref);
        if (found === null) return { notFound: `network ${ref} not found` } as const;
        if (isBuiltIn(found) || replacing?.uses.has(`network:${found.id}`) === true) continue;
        const standing = standingOf(ctx, "network", found);
        switch (standing.kind) {
          case "other":
            return { refusal: notOwned(`network ${found.name}`, standing.owner) } as const;
          case "yours":
            addAsked(targetOf("network", found));
            break;
          case "own":
          case "access":
          case "ancestor":
            break;
        }
      }
      for (const volume of facts.volumes) {
        if (isRuntimeResource(ctx.engineId, "volume", volume, volume)) {
          return { refusal: notOwned(`volume ${volume}`, null) } as const;
        }
        const found = yield* lookup(ctx, "volume", volume);
        if (found === null) {
          missing.push(volume);
          continue;
        }
        if (replacing?.uses.has(`volume:${found.id}`) === true) continue;
        const standing = standingOf(ctx, "volume", found);
        switch (standing.kind) {
          case "other":
            return { refusal: notOwned(`volume ${found.name}`, standing.owner) } as const;
          case "yours":
            addAsked(targetOf("volume", found));
            break;
          case "own":
          case "access":
            break;
          case "ancestor":
            ancestorTargets.push({ kind: "volume", found });
            break;
        }
      }
      return { asked: [...askedByKey.values()], missing, ancestorTargets } as const;
    });

    const evaluateAncestors = (ctx: Session, targets: ReadonlyArray<AncestorTarget>) =>
      Effect.forEach(targets, (target) =>
        target.kind === "container"
          ? evaluateExistingContainerTree(ctx, target.found, target.deps)
          : policyFor(ctx.bound.projectId).pipe(
              Effect.map(({ rules }) =>
                DockerPolicy.evaluateExistingVolume(target.found.json, rules),
              ),
            ),
      ).pipe(Effect.map(DockerPolicy.combinePolicyVerdicts));

    let checked = yield* named(current);
    if ("notFound" in checked) return yield* noSuch(conn, request, checked.notFound);
    if ("refusal" in checked) return yield* refuse(conn, request, checked.refusal);
    let ancestorApproved: ReadonlyArray<string> = [];
    let anyWaited = false;
    if (checked.ancestorTargets.length > 0) {
      const ancestorDecided = yield* decide(
        current,
        evaluateAncestors(current, checked.ancestorTargets),
        {
          operation: `creating ${label} using ancestor resources`,
          resource: listText(
            checked.ancestorTargets.map((target) => `${target.kind} ${target.found.name}`),
          ),
          key: `${requestKey(request, toJsonText(body))}\u0000ancestors`,
          conn,
        },
      );
      if ("refusal" in ancestorDecided)
        return yield* refuse(conn, request, ancestorDecided.refusal);
      ancestorApproved = ancestorDecided.approved;
      if (ancestorDecided.waited) {
        anyWaited = true;
        if (checked.asked.length > 0) {
          current = yield* refreshStandpoint(current);
          const stillValid = yield* named(current);
          if ("notFound" in stillValid) return yield* noSuch(conn, request, stillValid.notFound);
          if ("refusal" in stillValid) return yield* refuse(conn, request, stillValid.refusal);
          checked = stillValid;
        }
      }
    }
    if (checked.asked.length > 0) {
      const access = yield* askAccess(
        current,
        conn,
        request,
        checked.asked,
        `creating ${label}`,
        toJsonText(body),
      );
      if ("refused" in access) return access.refused;
      anyWaited = true;
    }
    if (anyWaited) {
      // While questions waited, delegation could end, names could move, access go (taking a
      // rebuild's slot with it) and the rules change.
      current = yield* refreshStandpoint(current);
      const rebuilt = yield* replacementFor(current, name);
      if (!rebuildStands(replacing, rebuilt)) return yield* refuse(conn, request, rebuildChanged);
      replacing = rebuilt;
      checked = yield* named(current);
      if ("notFound" in checked) return yield* noSuch(conn, request, checked.notFound);
      if ("refusal" in checked) return yield* refuse(conn, request, checked.refusal);
      if (checked.asked.length > 0) {
        return yield* refuse(conn, request, accessChanged(checked.asked));
      }
      const again = yield* recheckPolicy(current, evaluate, settled.approved, `creating ${label}`);
      if ("refusal" in again) return yield* refuse(conn, request, again.refusal);
      verdict = again.verdict;
      if (checked.ancestorTargets.length > 0) {
        const againAncestors = yield* recheckPolicy(
          current,
          evaluateAncestors(current, checked.ancestorTargets),
          ancestorApproved,
          `creating ${label} using ancestor resources`,
        );
        if ("refusal" in againAncestors)
          return yield* refuse(conn, request, againAncestors.refusal);
      }
    }
    // A named volume Docker would make implicitly is made here, so it is recorded as the thread's.
    const nonce = NodeCrypto.randomBytes(16).toString("hex");
    const madeAt = new Map<string, string>();
    const removeMade =
      checked.missing.length === 0
        ? Effect.void
        : removeMadeVolumes(current, nonce, checked.missing, madeAt);
    // Until Docker answers the create, a failure on the way takes what this request made with it.
    const orRemoveMade = <A, E, R>(effect: Effect.Effect<A, E, R>) =>
      effect.pipe(Effect.onError(() => removeMade));
    for (const volume of checked.missing) {
      const made = yield* orRemoveMade(
        createVolumeWithNonce(current, DockerPolicy.dockerImplicitVolume(body, volume), nonce),
      );
      if (made.answer.status === 201 && !made.existing) {
        madeAt.set(volume, text(record(made.answer.body).CreatedAt));
      }
      if (made.existing || made.answer.status !== 201) {
        yield* removeMade;
        if (made.existing) {
          return yield* refuse(
            conn,
            request,
            `Noli: volume ${volume} appeared while ${label} was being checked; run it again.`,
          );
        }
        // Passed on, the create would have Docker make the volume with no owner recorded.
        const detail = text(record(made.answer.body).message);
        return yield* respond(
          conn,
          request,
          made.answer.status,
          detail === "" ? `Noli: could not create volume ${volume}.` : detail,
        );
      }
    }

    const rewritten = record(
      // Windows containers can't; the rules have asked about each of those ports instead.
      current.docker.windowsContainers
        ? body
        : DockerPolicy.bindPortsToLoopback(body, ipv6Loopback),
    );
    const bound = windowsHost
      ? DockerWindowsPaths.windowsBindsAsChecked(rewritten, checkedPaths)
      : rewritten;
    // A rebuilt service stays yours, so it carries no Noli labels.
    const outgoing =
      replacing === null
        ? { ...bound, Labels: stampLabels(current, rewritten.Labels) }
        : {
            ...bound,
            Labels: Object.fromEntries(
              Object.entries(record(rewritten.Labels)).filter(([key]) => !NOLI_LABEL.test(key)),
            ),
          };
    // Docker reads only `name` and `platform` from the query; dockerode repeats the body there.
    const query = new URLSearchParams();
    for (const key of ["name", "platform"]) {
      const value = request.query.get(key);
      if (value !== null) query.set(key, value);
    }
    // A revoke while this was checked or made its volumes takes the rebuild's footing with it.
    const rebuilding = replacing;
    const revoked =
      rebuilding !== null &&
      (yield* bookkept(
        current,
        Effect.sync(() => replacementRevoked(current, rebuilding, revokes)),
      ));
    if (revoked) {
      yield* removeMade;
      return yield* refuse(conn, request, rebuildChanged);
    }
    const startedMs = current.nowMs;
    const result = yield* orRemoveMade(
      forward(conn, request, {
        query,
        body: Buffer.from(toJsonText(outgoing)),
        mode: { kind: "capture" },
      }),
    );
    const id = text(record(parseJson(result.body)).Id);
    const slot = slotKey(current.engineId, name);
    if (result.status === 201 && current.bound.slots.get(slot) === replacing) {
      current.bound.slots.delete(slot);
    }
    if (result.status !== 201 || id === "") {
      // What this create made for itself goes with it; the CLI's retry after a pull makes it again.
      if (result.status !== 201) yield* removeMade;
      yield* release(conn);
      return outcomeOf(result);
    }

    const inspect = yield* current.docker.send(
      "inspect container",
      "GET",
      INSPECT_PATHS.container(id),
    );
    const json = record(inspect.body);
    const createdAtMs = timeMs(json.Created) || startedMs;
    const bindRoots = verdict.kind === "allow" ? verdict.bindRoots : [];
    if (rebuilding !== null) {
      // Access of its own, never ownership: deleting the thread never removes the service.
      const grant: DockerResources.DockerAccessRow = {
        engineId: current.engineId,
        threadId: current.bound.threadId,
        kind: "container",
        dockerId: id,
        createdAtMs,
        grantedAtMs: yield* Clock.currentTimeMillis,
        startChecked: replacementStartChecked(json),
        bindRoots,
        replacementOf: rebuilding.originalId,
      };
      // In the mirror before the lock is released, so a revoke from then on ends it; revoked while
      // Docker made it, it stays yours, with no access for the thread.
      const persist = yield* bookkept(
        current,
        Effect.suspend(() =>
          replacementRevoked(current, rebuilding, revokes)
            ? Effect.succeed(Effect.void)
            : resources.grantAccessNow([grant]),
        ),
      );
      // It stays live and pending for the next write; a restart before then would forget its
      // start check, so the thread hears of it.
      yield* persist.pipe(
        Effect.catch((cause) =>
          Effect.logWarning("Could not record access to a rebuilt Docker service.", cause).pipe(
            Effect.andThen(
              approvals.notice(
                current.bound.threadId,
                `Noli could not save this thread's access to rebuilt container ${name} and keeps retrying; if Noli restarts first, the thread loses that access${grant.startChecked ? " and Docker can start the container without its bind mount checks" : ""}.`,
              ),
            ),
          ),
        ),
      );
      yield* release(conn);
      return outcomeOf(result);
    }
    // Its anonymous volumes are the thread's too: made by this create, so new and unrecorded.
    // They are recorded first, so they don't count as yours when its start check is decided.
    const namedVolumes = new Set(facts.volumes);
    for (const mount of Array.isArray(json.Mounts) ? json.Mounts.map(record) : []) {
      const volume = text(mount.Name);
      if (mount.Type !== "volume" || volume === "" || namedVolumes.has(volume)) continue;
      if (rowOf(current, "volume", volume) !== undefined) continue;
      const found = yield* resolve(current, "volume", volume);
      if (
        found !== null &&
        record(found.json.Labels)["com.docker.volume.anonymous"] !== undefined &&
        found.createdAtMs >= startedMs - 2000
      ) {
        yield* writeRow(newRow(current, "volume", volume, { createdAtMs: found.createdAtMs }));
      }
    }
    yield* writeRow(
      newRow(current, "container", id, {
        createdAtMs,
        startChecked: yield* ownStartChecked(current, json, id, current.bound.threadId),
        bindRoots,
      }),
    );
    yield* release(conn);
    return outcomeOf(result);
  });

  const volumeCreate = Effect.fnUntraced(function* (
    session: Session,
    conn: ProxyConnection,
    request: Request,
  ) {
    const read = yield* readJson(conn, request, DockerPolicy.DOCKER_BODY_KEYS.volumeCreate);
    if ("refused" in read) return read.refused;
    const name = text(read.body.Name);
    if (name !== "" && isRuntimeResource(session.engineId, "volume", name, name)) {
      return yield* refuse(conn, request, notOwned(`volume ${name}`, null));
    }
    const settled = yield* settle(
      session,
      conn,
      request,
      policyFor(session.bound.projectId).pipe(
        Effect.map(({ rules }) => DockerPolicy.evaluateVolumeCreate(read.body, rules)),
      ),
      `creating volume ${name}`,
      `volume ${name}`,
      toJsonText(read.body),
    );
    if ("refused" in settled) return settled.refused;
    const current = settled.waited ? yield* refreshStandpoint(session) : session;
    if (name !== "" && isRuntimeResource(current.engineId, "volume", name, name)) {
      return yield* refuse(conn, request, notOwned(`volume ${name}`, null));
    }
    const { answer, existing } = yield* createVolumeWithNonce(
      current,
      read.body,
      NodeCrypto.randomBytes(16).toString("hex"),
    );
    if (existing) {
      // Docker answers with the volume that already has the name: only one in scope or an active
      // ancestor's is shown.
      const json = record(answer.body);
      const standing = standingOf(current, "volume", {
        id: text(json.Name),
        createdAtMs: timeMs(json.CreatedAt),
      });
      switch (standing.kind) {
        case "own":
        case "access":
        case "ancestor":
          break;
        case "yours":
        case "other":
          return yield* refuse(
            conn,
            request,
            notOwned(`volume ${name}`, standing.kind === "other" ? standing.owner : null),
          );
      }
    }
    const body = Buffer.from(toJsonText(answer.body ?? {}));
    yield* Effect.promise(() =>
      conn.respond(
        Buffer.concat([
          Buffer.from(
            `HTTP/1.1 ${answer.status} ${answer.status === 201 ? "Created" : "Error"}\r\nContent-Type: application/json\r\nContent-Length: ${body.length}\r\n\r\n`,
          ),
          body,
        ]),
      ),
    );
    return "next" as const;
  });

  const networkCreate = Effect.fnUntraced(function* (
    session: Session,
    conn: ProxyConnection,
    request: Request,
  ) {
    const read = yield* readJson(conn, request, DockerPolicy.DOCKER_BODY_KEYS.networkCreate);
    if ("refused" in read) return read.refused;
    const outgoing = { ...read.body, Labels: stampLabels(session, read.body.Labels) };
    const result = yield* forward(conn, request, {
      body: Buffer.from(toJsonText(outgoing)),
      mode: { kind: "capture" },
    });
    const id = text(record(parseJson(result.body)).Id);
    if (result.status === 201 && id !== "") yield* writeRow(newRow(session, "network", id));
    yield* release(conn);
    return outcomeOf(result);
  });

  /**
   * May the thread put `name` on an image? Only when it names nothing now, is a recorded tag of
   * an image in its scope, or is one of its tag-only names. Null when allowed, else the owner.
   */
  const tagClaim = Effect.fnUntraced(function* (session: Session, name: string) {
    const looked = yield* lookup(session, "image", name).pipe(
      Effect.map((found) => ({ found }) as const),
      Effect.catchTags({
        DockerLookupFailed: (error) => Effect.succeed({ failed: error.message } as const),
      }),
    );
    if ("failed" in looked) {
      return { allowed: false, currentId: null, refusal: looked.failed } as const;
    }
    const current = looked.found;
    if (current === null) return { allowed: true, currentId: null } as const;
    if (ownImageNamed(session, name)) return { allowed: true, currentId: current.id } as const;
    const tagOnly = rowOf(session, "tag", DockerResources.dockerTagRowId(current.id, name));
    if (tagOnly !== undefined && inScope(session, tagOnly.owner)) {
      return { allowed: true, currentId: current.id } as const;
    }
    return {
      allowed: false,
      currentId: current.id,
      owner: rowOf(session, "image", current.id)?.owner ?? null,
    } as const;
  });

  /** Records `name` as the thread's on `imageId`: in its row when in scope, else tag-only. */
  const recordTag = Effect.fnUntraced(function* (session: Session, imageId: string, name: string) {
    for (const row of session.rows.values()) {
      if (row.kind === "tag" && DockerResources.parseDockerTagRowId(row.dockerId).name === name) {
        if (inScope(session, row.owner)) {
          yield* resources
            .remove(session.engineId, [{ kind: "tag", dockerId: row.dockerId }])
            .pipe(Effect.ignore);
        }
      }
    }
    const image = rowOf(session, "image", imageId);
    if (image !== undefined && inScope(session, image.owner)) {
      if (!image.tags.includes(name)) {
        yield* resources
          .update(session.engineId, "image", imageId, { tags: [...image.tags, name] })
          .pipe(Effect.ignore);
      }
      return;
    }
    yield* writeRow(newRow(session, "tag", DockerResources.dockerTagRowId(imageId, name)));
  });

  /** Puts `name` on `imageId` under both turns; the refusal message, or null when tagged. */
  const applyTag = Effect.fnUntraced(function* (session: Session, imageId: string, name: string) {
    return yield* resources.withTurns(
      session.engineId,
      [`image:${imageId}`, `name:${name}`],
      Effect.gen(function* () {
        const claim = yield* tagClaim(session, name);
        if (claim.currentId === imageId) return null;
        if (!claim.allowed) {
          return "refusal" in claim ? claim.refusal : notOwned(`the tag ${name}`, claim.owner);
        }
        const colon = name.lastIndexOf(":");
        const query = new URLSearchParams({
          repo: name.slice(0, colon),
          tag: name.slice(colon + 1),
        });
        const answer = yield* session.docker.send(
          "tag image",
          "POST",
          `/images/${encodeURIComponent(imageId)}/tag?${query}`,
        );
        if (answer.status !== 201) {
          return `Noli: Docker could not tag ${name}: ${text(record(answer.body).message)}`;
        }
        yield* recordTag(session, imageId, name);
        return null;
      }),
    );
  });

  /** Images the inventory holds now, to tell a build's or pull's new image from a reused one. */
  const imageIdsNow = (session: Session) => {
    const ids = new Set<string>();
    for (const entry of session.view.entries.values())
      if (entry.kind === "image") ids.add(entry.id);
    return ids;
  };

  /** A build's or pull's image: new is the thread's; another thread's is marked shared. */
  const claimImage = Effect.fnUntraced(function* (
    session: Session,
    imageId: string,
    existedBefore: boolean,
    tags: ReadonlyArray<string>,
    intermediates: ReadonlyArray<string> = [],
  ) {
    const row = rowOf(session, "image", imageId);
    if (!existedBefore && row === undefined) {
      yield* writeRow(newRow(session, "image", imageId, { tags, intermediates }));
      return;
    }
    if (row !== undefined && row.owner.kind === "thread" && !inScope(session, row.owner)) {
      if (!row.shared) {
        yield* resources
          .update(session.engineId, "image", imageId, { shared: true })
          .pipe(Effect.ignore);
      }
    }
    for (const tag of tags) yield* recordTag(session, imageId, tag);
  });

  const pull = Effect.fnUntraced(function* (
    session: Session,
    conn: ProxyConnection,
    request: Request,
  ) {
    const key = normalizeImageReference(
      request.query.get("fromImage") ?? "",
      request.query.get("tag") ?? "",
    );
    if (key === null) {
      return yield* refuse(
        conn,
        request,
        "Noli: pulling every tag of an image isn't allowed; pull each tag by name.",
      );
    }
    const byDigest = key.includes("@");
    // The tag lands in the stream's last moments with nothing before it, so the pull holds its
    // name's turn for the whole request.
    return yield* resources.withTurns(
      session.engineId,
      [`name:${key}`],
      Effect.gen(function* () {
        const claim = byDigest ? null : yield* tagClaim(session, key);
        const before = imageIdsNow(session);
        const watch = yield* resources.watchNames(session.engineId, [key]);
        // The stream's end waits for the row, so what the client does next finds it.
        const result = yield* forward(conn, request, {
          mode: { kind: "lines", filter: (line) => line },
        }).pipe(Effect.ensuring(Effect.sync(() => watch.release())));
        if (result.status === 200) {
          const pulled = yield* resolve(session, "image", key);
          if (pulled !== null && session.view.state.listed) {
            const recordable = claim?.allowed === true && !watch.taggedOutside();
            yield* claimImage(
              session,
              pulled.id,
              before.has(pulled.id),
              recordable && claim?.currentId !== pulled.id ? [key] : [],
            );
          }
        }
        if (result.linesOpen) {
          yield* Effect.promise(() => conn.endLines([]));
          return "next" as const;
        }
        return outcomeOf(result);
      }),
    );
  });

  /**
   * The untagged parents a classic build made, child first: the image's parent chain while each
   * parent is one of the steps the build ran (not a cache hit, not its base).
   */
  const parentsMade = Effect.fnUntraced(function* (
    session: Session,
    imageId: string,
    made: ReadonlySet<string>,
  ) {
    const parents: Array<string> = [];
    let current = yield* resolve(session, "image", imageId);
    while (current !== null && parents.length < made.size) {
      const parent = text(current.json.Parent);
      if (parent === "" || !made.has(shortImageId(parent))) break;
      parents.push(parent);
      current = yield* resolve(session, "image", parent);
    }
    return parents;
  });

  const build = Effect.fnUntraced(function* (
    session: Session,
    conn: ProxyConnection,
    request: Request,
  ) {
    if (request.query.get("version") === "2") {
      return yield* refuse(
        conn,
        request,
        "Noli: BuildKit builds over /build aren't supported through this socket; build with docker buildx (the default) or the classic builder.",
      );
    }
    const query = new URLSearchParams(request.query);
    // A built-in network named by ID is checked, and passed on, by its name.
    const mode = DockerPolicy.dockerNetworkModeTarget(query.get("networkmode") ?? "");
    if (mode?.kind === "network") {
      const builtIn = yield* builtInNetworkNames(session, [mode.ref]);
      for (const name of builtIn.values()) query.set("networkmode", name);
    }
    const evaluateBuild = policyFor(session.bound.projectId).pipe(
      Effect.map(({ rules }) => DockerPolicy.evaluateBuild(query, rules)),
    );
    let current = session;
    const settled = yield* settle(current, conn, request, evaluateBuild, "this build", "build");
    if ("refused" in settled) return settled.refused;
    if (settled.waited) current = yield* refreshStandpoint(current);
    // Build steps join that network or container: in scope, an active ancestor's, or yours once you give access.
    const joins = DockerPolicy.dockerNetworkModeTarget(query.get("networkmode") ?? "");
    const checkJoined = Effect.fnUntraced(function* (ctx: Session) {
      if (joins === null) return { kind: "none" } as const;
      const joined = yield* lookup(ctx, joins.kind, joins.ref);
      if (joined === null) {
        return {
          kind: "notFound",
          message:
            joins.kind === "container"
              ? `No such container: ${joins.ref}`
              : `network ${joins.ref} not found`,
        } as const;
      }
      if (joins.kind === "network" && isBuiltIn(joined)) return { kind: "builtin" } as const;
      const standing = standingOf(ctx, joins.kind, joined);
      switch (standing.kind) {
        case "other":
          return {
            kind: "refusal",
            message: notOwned(`${joins.kind} ${joined.name}`, standing.owner),
          } as const;
        case "yours":
          return {
            kind: "ask",
            joined,
            targets: [targetOf(joins.kind, joined)],
            operation: `building on your ${joins.kind} ${joined.name}`,
          } as const;
        case "access":
          return { kind: "ok", joined } as const;
        case "own": {
          if (joins.kind === "container") {
            const deps = yield* inspectContainerDependencies(ctx, joined.json, {
              rootId: joined.id,
              strict: true,
              collectVolumes: false,
            });
            if (!standing.row.adopted) {
              const expired = expiredAncestorOwnedUsed(ctx.lineage, ctx.bound.threadId, deps);
              if (expired.kind === "unavailable") {
                return { kind: "refusal", message: LINEAGE_UNAVAILABLE } as const;
              }
              if (expired.kind === "expired") {
                return {
                  kind: "refusal",
                  message: expiredAncestorRefusal(joined.name, expired.resources),
                } as const;
              }
            }
            const missing = deps.yours.filter(
              (target) => accessOf(ctx, target.kind, target) === undefined,
            );
            if (missing.length > 0) {
              return {
                kind: "ask",
                joined,
                targets: missing,
                operation: `building on ${joined.name}, which uses ${listText(missing.map((target) => `your ${target.kind} ${target.name}`))}`,
              } as const;
            }
          }
          return { kind: "ok", joined } as const;
        }
        case "ancestor": {
          if (joins.kind === "network") return { kind: "ok", joined } as const;
          const deps = yield* inspectContainerDependencies(ctx, joined.json, {
            rootId: joined.id,
            strict: true,
            collectVolumes: true,
          });
          const foreignRefusal = ancestorForeignDepsRefusal(ctx, joined.name, deps);
          if (foreignRefusal !== null) return { kind: "refusal", message: foreignRefusal } as const;
          const missing = deps.yours.filter(
            (target) => accessOf(ctx, target.kind, target) === undefined,
          );
          return { kind: "ancestorContainer", joined, deps, missing } as const;
        }
      }
    });
    let joinState = yield* checkJoined(current);
    if (joinState.kind === "notFound") return yield* noSuch(conn, request, joinState.message);
    if (joinState.kind === "refusal") return yield* refuse(conn, request, joinState.message);
    let anyWaited = false;
    let ancestorApproved: ReadonlyArray<string> = [];
    if (joinState.kind === "ancestorContainer") {
      const ancestorDecided = yield* decide(
        current,
        evaluateExistingContainerTree(current, joinState.joined, joinState.deps),
        {
          operation: `building on ancestor container ${joinState.joined.name}`,
          resource: `container ${joinState.joined.name}`,
          key: `${requestKey(request, "")}\u0000build-ancestor:${joinState.joined.id}`,
          conn,
        },
      );
      if ("refusal" in ancestorDecided)
        return yield* refuse(conn, request, ancestorDecided.refusal);
      ancestorApproved = ancestorDecided.approved;
      if (ancestorDecided.waited) anyWaited = true;
      if (joinState.missing.length > 0) {
        if (ancestorDecided.waited) {
          current = yield* refreshStandpoint(current);
          const stillValid = yield* checkJoined(current);
          if (stillValid.kind === "notFound")
            return yield* noSuch(conn, request, stillValid.message);
          if (stillValid.kind === "refusal")
            return yield* refuse(conn, request, stillValid.message);
          joinState = stillValid;
        }
        if (joinState.kind === "ancestorContainer" && joinState.missing.length > 0) {
          const asked = yield* askAccess(
            current,
            conn,
            request,
            joinState.missing,
            `building on ancestor container ${joinState.joined.name}, which uses ${listText(joinState.missing.map((target) => `your ${target.kind} ${target.name}`))}`,
          );
          if ("refused" in asked) return asked.refused;
          anyWaited = true;
        }
      }
    } else if (joinState.kind === "ask") {
      const asked = yield* askAccess(
        current,
        conn,
        request,
        joinState.targets,
        joinState.operation,
      );
      if ("refused" in asked) return asked.refused;
      anyWaited = true;
    }
    if (anyWaited) {
      current = yield* refreshStandpoint(current);
      joinState = yield* checkJoined(current);
      if (joinState.kind === "notFound") return yield* noSuch(conn, request, joinState.message);
      if (joinState.kind === "refusal") return yield* refuse(conn, request, joinState.message);
      if (joinState.kind === "ask") {
        return yield* refuse(conn, request, accessChanged(joinState.targets));
      }
      if (joinState.kind === "ancestorContainer") {
        if (joinState.missing.length > 0) {
          return yield* refuse(conn, request, accessChanged(joinState.missing));
        }
        const againAncestor = yield* recheckPolicy(
          current,
          evaluateExistingContainerTree(current, joinState.joined, joinState.deps),
          ancestorApproved,
          `building on ancestor container ${joinState.joined.name}`,
        );
        if ("refusal" in againAncestor) return yield* refuse(conn, request, againAncestor.refusal);
      }
      const againBuild = yield* recheckPolicy(
        current,
        evaluateBuild,
        settled.approved,
        "this build",
      );
      if ("refusal" in againBuild) return yield* refuse(conn, request, againBuild.refusal);
    }
    if (joins !== null && "joined" in joinState) {
      // By ID: the name checked could name another by now.
      query.set(
        "networkmode",
        joins.kind === "container" ? `container:${joinState.joined.id}` : joinState.joined.id,
      );
    }
    const tags: Array<string> = [];
    for (const tag of request.query.getAll("t")) {
      const name = tagName(tag);
      if (name === null || name.includes("@")) {
        return yield* refuse(conn, request, `Noli: ${tag} isn't a tag a build can apply.`);
      }
      tags.push(name);
    }
    query.delete("t");
    // A quiet build streams only the image ID, with no steps and no `aux`: it is run verbose and
    // its stream cut back to that ID, so the image is still recorded and tagged.
    const quiet = ["1", "true"].includes(request.query.get("q") ?? "");
    query.delete("q");
    const labels = (() => {
      try {
        return JSON.parse(request.query.get("labels") ?? "{}") as unknown;
      } catch {
        return {};
      }
    })();
    query.set("labels", toJsonText(stampLabels(current, labels)));
    const before = imageIdsNow(current);
    let imageId = "";
    let failed = false;
    const steps = classicBuildSteps();
    const result = yield* forward(conn, request, {
      query,
      mode: {
        kind: "lines",
        filter: (line) => {
          const json = record(parseJson(Buffer.from(line)));
          const id = text(record(json.aux).ID);
          if (id !== "") imageId = id;
          const error = json.error !== undefined || json.errorDetail !== undefined;
          if (error) failed = true;
          steps.read(text(json.stream));
          return quiet && !error ? null : line;
        },
      },
    });
    if (!result.linesOpen) return outcomeOf(result);
    const extra: Array<string> = [];
    if (!failed && imageId !== "") {
      if (quiet) extra.push(toJsonText({ stream: `${imageId}\n` }));
      const intermediates = before.has(imageId)
        ? []
        : yield* parentsMade(current, imageId, steps.made);
      yield* claimImage(current, imageId, before.has(imageId), [], intermediates);
      // Tags are applied by the proxy with the tag rule, so a build can't take one of yours.
      for (const tag of tags) {
        const refusal = yield* applyTag(current, imageId, tag);
        if (refusal !== null) {
          extra.push(toJsonText({ errorDetail: { message: refusal }, error: refusal }));
          break;
        }
        if (!quiet) extra.push(toJsonText({ stream: `Successfully tagged ${tag}\n` }));
      }
    }
    yield* Effect.promise(() => conn.endLines(extra));
    return "next" as const;
  });

  const imageTag = Effect.fnUntraced(function* (
    session: Session,
    conn: ProxyConnection,
    request: Request,
    ref: string,
  ) {
    // Any image is readable: a new name on one out of scope is recorded as a tag-only row.
    const source = yield* lookup(session, "image", ref);
    if (source === null) return yield* noSuch(conn, request, `No such image: ${ref}`);
    const name = normalizeImageReference(
      request.query.get("repo") ?? "",
      request.query.get("tag") || "latest",
    );
    if (name === null || name.includes("@")) return yield* pass(conn, request);
    const refusal = yield* applyTag(session, source.id, name);
    if (refusal !== null) return yield* refuse(conn, request, refusal);
    yield* Effect.promise(() =>
      conn.respond(Buffer.from("HTTP/1.1 201 Created\r\nContent-Length: 0\r\n\r\n")),
    );
    return "next" as const;
  });

  /**
   * By name, only one of the thread's recorded tags; by ID, only when every tag it has is
   * recorded, untagging all but one first. Always `noprune=true&force=false`.
   */
  const imageRemove = Effect.fnUntraced(function* (
    session: Session,
    conn: ProxyConnection,
    request: Request,
    ref: string,
  ) {
    const image = yield* lookup(session, "image", ref);
    if (image === null) return yield* noSuch(conn, request, `No such image: ${ref}`);
    const removed = yield* removeImage(session, session, image, ref, (id, query) =>
      forward(conn, request, id === null ? { query } : { path: `/images/${id}`, query }).pipe(
        Effect.map(outcomeOf),
      ),
    );
    return "refusal" in removed ? yield* refuse(conn, request, removed.refusal) : removed.done;
  });

  /** The tag `ref` names when it is one of the thread's tag-only names on an image out of scope. */
  const ownTagOnly = (who: Standpoint, image: Resolved, ref: string) => {
    if (inScope(who, ownerOf(who, "image", image)?.owner)) return null;
    const name = tagName(ref) ?? ref;
    const row = rowOf(who, "tag", DockerResources.dockerTagRowId(image.id, name));
    return row !== undefined && inScope(who, row.owner) ? name : null;
  };

  /**
   * Removes an image for a thread (`who`) or you (null). A thread's: in its scope, not kept; by
   * name only a recorded tag, by ID only with every tag recorded (the others untagged first, as
   * Docker removes by ID only with one name left). `remove` sends the last call (null: by name).
   */
  const removeImage = Effect.fnUntraced(function* <A, R>(
    engine: Pick<Standpoint, "docker" | "engineId">,
    who: Standpoint | null,
    image: Resolved,
    ref: string,
    remove: (id: string | null, query: URLSearchParams) => Effect.Effect<A, never, R>,
  ) {
    const tagsOf = (found: Resolved) =>
      (Array.isArray(found.json.RepoTags) ? found.json.RepoTags : [])
        .map(text)
        .filter((tag) => tag !== "" && tag !== "<none>:<none>");
    /** The row and the refusal for a thread's removal of the image as it is now. */
    const checked = (found: Resolved, byId: boolean) => {
      const row = who === null ? null : ownerOf(who, "image", found);
      if (who !== null && (row === null || !inScope(who, row.owner))) {
        return {
          row,
          refusal:
            row !== null && isActiveAncestor(who.lineage, row.owner)
              ? ancestorWriteRefusal(`image ${ref}`, "remove")
              : notOwned(`image ${ref}`, row?.owner ?? null),
        } as const;
      }
      if (row !== null && row.keep !== null) {
        return { row, refusal: `Noli: image ${ref} is kept; ask the user.` } as const;
      }
      const foreign =
        !byId || row === null ? [] : tagsOf(found).filter((tag) => !row.tags.includes(tag));
      if (foreign.length > 0) {
        return {
          row,
          refusal: `Noli: image ${ref} has other tags (${foreign.join(", ")}), so it can't be removed.`,
        } as const;
      }
      return { row, refusal: null } as const;
    };
    const byId = image.id.replace(/^sha256:/, "").startsWith(ref.replace(/^sha256:/, ""));
    const { docker, engineId } = engine;
    const query = new URLSearchParams({ noprune: "true", force: "false" });
    const tagOnly = who === null || byId ? null : ownTagOnly(who, image, ref);
    if (tagOnly !== null) {
      // Its own name on an image out of scope: only untagged, never the image itself.
      return yield* resources.withTurns(
        engineId,
        [`image:${image.id}`, `name:${tagOnly}`],
        Effect.gen(function* () {
          const now = yield* resolve({ docker }, "image", tagOnly);
          if (now?.id !== image.id) {
            return { refusal: `Noli: ${tagOnly} moved; try again.` } as const;
          }
          if (tagsOf(now).every((tag) => (tagName(tag) ?? tag) === tagOnly)) {
            return {
              refusal: `Noli: ${tagOnly} is the last name of an image this thread doesn't own, so removing it would remove the image; ask the user.`,
            } as const;
          }
          return { done: yield* remove(null, query) } as const;
        }),
      );
    }
    const first = checked(image, byId);
    if (first.refusal !== null) return { refusal: first.refusal } as const;
    const { row } = first;
    const repoTags = tagsOf(image);
    const intermediates =
      (yield* resources.rows(engineId)).get(DockerResources.dockerRowKey("image", image.id))
        ?.intermediates ?? [];
    const thenIntermediates = <B extends object>(removed: B) =>
      intermediates.length === 0
        ? Effect.succeed(removed)
        : removeIntermediates(engine, image.id, intermediates).pipe(Effect.as(removed));
    if (!byId) {
      const name = tagName(ref) ?? ref;
      if (row !== null && !row.tags.includes(name)) {
        return {
          refusal: `Noli: the tag ${name} isn't one this thread made, so it can't remove it.`,
        } as const;
      }
      return yield* resources
        .withTurns(
          engineId,
          [`image:${image.id}`, `name:${name}`],
          Effect.gen(function* () {
            const now = yield* resolve({ docker }, "image", name);
            if (now?.id !== image.id)
              return { refusal: `Noli: ${name} moved; try again.` } as const;
            const again = checked(now, false);
            if (again.refusal !== null) return { refusal: again.refusal } as const;
            return { done: yield* remove(null, query) } as const;
          }),
        )
        .pipe(Effect.flatMap(thenIntermediates));
    }
    // Sorted, so two removals that read an image's tags at different moments can't deadlock.
    const turns = [`image:${image.id}`, ...repoTags.map((tag) => `name:${tag}`)].toSorted();
    return yield* resources
      .withTurns(
        engineId,
        turns,
        Effect.gen(function* () {
          // Checked again under the turns: tags or ownership may have changed while waiting.
          const now = yield* resolve({ docker }, "image", image.id);
          if (
            now === null ||
            tagsOf(now).toSorted().join("\n") !== repoTags.toSorted().join("\n")
          ) {
            return { refusal: `Noli: image ${ref} changed; try again.` } as const;
          }
          const again = checked(now, true);
          if (again.refusal !== null) return { refusal: again.refusal } as const;
          for (const tag of repoTags.slice(1)) {
            const now = yield* resolve({ docker }, "image", tag);
            if (now?.id !== image.id) continue;
            yield* docker.send("untag image", "DELETE", `/images/${tag}?${query}`);
          }
          return { done: yield* remove(image.id, query) } as const;
        }),
      )
      .pipe(Effect.flatMap(thenIntermediates));
  });

  /**
   * Once a classic build's image is gone, the parents its build made, child first. One that got
   * a tag, a child of someone else's or a container stops the walk: Docker refuses it, so it stays.
   */
  const removeIntermediates = Effect.fnUntraced(
    function* (
      engine: Pick<Standpoint, "docker" | "engineId">,
      imageId: string,
      intermediates: ReadonlyArray<string>,
    ) {
      if ((yield* resolve(engine, "image", imageId)) !== null) return;
      for (const id of intermediates) {
        const removed = yield* resources.withTurns(
          engine.engineId,
          [`image:${id}`],
          Effect.gen(function* () {
            const found = yield* resolve(engine, "image", id);
            const tags = Array.isArray(found?.json.RepoTags) ? found.json.RepoTags : [];
            if (found === null || tags.some((tag) => text(tag) !== "<none>:<none>")) return false;
            const answer = yield* engine.docker.send(
              "remove image",
              "DELETE",
              `/images/${id}?noprune=true&force=false`,
            );
            return answer.status === 200;
          }),
        );
        if (!removed) return;
      }
    },
    Effect.catchCause((cause) =>
      Effect.logWarning("Could not remove a build's intermediate images.", cause),
    ),
  );

  /**
   * The container a path names, when the thread may act on it: its own, the project's when
   * granted, an active ancestor's (only when `allowAncestor` is set), or one of yours it has
   * access to, asking for access first unless it only reads. Else the refusal sent.
   */
  const ownContainer = Effect.fnUntraced(function* (
    session: Session,
    conn: ProxyConnection,
    request: Request,
    ref: string,
    operation: string,
    options: {
      /** A read that needs no access to one of yours. */
      readonly read?: boolean;
      /** Whether an active ancestor's container is allowed for this operation. */
      readonly allowAncestor?: boolean;
      readonly composeHint?: boolean;
    } = {},
  ) {
    const found = yield* lookup(session, "container", ref);
    if (found === null) return { missing: true } as const;
    const standing = standingOf(session, "container", found);
    switch (standing.kind) {
      case "other":
        return {
          refused: yield* refuse(
            conn,
            request,
            notOwned(`container ${found.name}`, standing.owner),
          ),
        } as const;
      case "ancestor":
        if (options.allowAncestor === true) {
          return { found, standing, waited: false } as const;
        }
        return {
          refused: yield* refuse(
            conn,
            request,
            ancestorWriteRefusal(
              `container ${found.name}`,
              operation,
              options.composeHint === true,
            ),
          ),
        } as const;
      case "yours":
        if (options.read === true) return { found, standing, waited: false } as const;
        {
          const asked = yield* askAccess(
            session,
            conn,
            request,
            [targetOf("container", found)],
            `${operation} your container ${found.name}`,
          );
          if ("refused" in asked) return { refused: asked.refused } as const;
          const grant = accessOf(session, "container", found)!;
          return {
            found,
            standing: { kind: "access", grant } satisfies Standing,
            waited: true,
          } as const;
        }
      case "own":
      case "access":
        return { found, standing, waited: false } as const;
    }
  });

  /**
   * The thread's own container uses resources of an ancestor or of yours: exec, attach, archive,
   * start, restart and unpause check expired ancestor dependencies (exempting only an adopted
   * subject container) and ask access for any user resource it touches.
   */
  const touchesCheck = Effect.fnUntraced(function* (
    session: Session,
    conn: ProxyConnection,
    request: Request,
    container: Resolved,
    subjectAdopted: boolean,
    operation: string,
  ) {
    const deps = yield* inspectContainerDependencies(session, container.json, {
      rootId: container.id,
      strict: true,
      collectVolumes: false,
    });
    if (!subjectAdopted) {
      const expired = expiredAncestorOwnedUsed(session.lineage, session.bound.threadId, deps);
      if (expired.kind === "unavailable") {
        return { refused: yield* refuse(conn, request, LINEAGE_UNAVAILABLE) } as const;
      }
      if (expired.kind === "expired") {
        return {
          refused: yield* refuse(
            conn,
            request,
            expiredAncestorRefusal(container.name, expired.resources),
          ),
        } as const;
      }
    }
    const missing = deps.yours.filter(
      (target) => accessOf(session, target.kind, target) === undefined,
    );
    if (missing.length === 0) return { waited: false } as const;
    const asked = yield* askAccess(
      session,
      conn,
      request,
      missing,
      `${operation} ${container.name}, which uses ${listText(missing.map((target) => `your ${target.kind} ${target.name}`))}`,
    );
    return "refused" in asked ? ({ refused: asked.refused } as const) : ({ waited: true } as const);
  });

  /** Holds the connection in the thread's open streams while it runs, for Revoke and expiry teardown. */
  const streaming = <A, E, R>(
    session: Session,
    conn: ProxyConnection,
    containerId: string,
    readOnly: boolean,
    effect: Effect.Effect<A, E, R>,
  ) =>
    Effect.acquireUseRelease(
      Effect.sync(() => session.bound.streams.set(conn, { containerId, readOnly })),
      () => effect,
      () => Effect.sync(() => session.bound.streams.delete(conn)),
    );

  /** The roots a rebuilt service's or own container's starts are checked against, if any. */
  const startCheckOf = (session: Standpoint, standing: Standing) =>
    standing.kind === "own"
      ? rowCheck(standing.row)
      : standing.kind === "access" && standing.grant.replacementOf !== null
        ? { ...accessCheck(standing.grant), projectId: session.bound.projectId }
        : null;

  const containerStart = Effect.fnUntraced(function* (
    session: Session,
    conn: ProxyConnection,
    request: Request,
    ref: string,
    operation: string,
  ) {
    let current = session;
    const own = yield* ownContainer(current, conn, request, ref, operation, { composeHint: true });
    if ("missing" in own) return yield* noSuchContainer(conn, request, ref);
    if ("refused" in own) return own.refused;
    let waited = own.waited;
    let standing: Standing = own.standing;
    let container = own.found;
    if (standing.kind === "own") {
      const touched = yield* touchesCheck(
        current,
        conn,
        request,
        container,
        standing.row.adopted,
        operation,
      );
      if ("refused" in touched) return touched.refused;
      if (touched.waited) waited = true;
    }
    if (waited) {
      current = yield* refreshStandpoint(current);
      const refreshed = yield* lookup(current, "container", container.id);
      if (refreshed === null) return yield* noSuchContainer(conn, request, ref);
      container = refreshed;
      standing = standingOf(current, "container", container);
      switch (standing.kind) {
        case "other":
          return yield* refuse(
            conn,
            request,
            notOwned(`container ${container.name}`, standing.owner),
          );
        case "ancestor":
          return yield* refuse(
            conn,
            request,
            ancestorWriteRefusal(`container ${container.name}`, operation, true),
          );
        case "yours":
          return yield* refuse(conn, request, accessChanged([targetOf("container", container)]));
        case "own": {
          const deps = yield* inspectContainerDependencies(current, container.json, {
            rootId: container.id,
            strict: true,
            collectVolumes: false,
          });
          if (!standing.row.adopted) {
            const expired = expiredAncestorOwnedUsed(current.lineage, current.bound.threadId, deps);
            if (expired.kind === "unavailable") {
              return yield* refuse(conn, request, LINEAGE_UNAVAILABLE);
            }
            if (expired.kind === "expired") {
              return yield* refuse(
                conn,
                request,
                expiredAncestorRefusal(container.name, expired.resources),
              );
            }
          }
          const lost = deps.yours.filter(
            (target) => accessOf(current, target.kind, target) === undefined,
          );
          if (lost.length > 0) return yield* refuse(conn, request, accessChanged(lost));
          break;
        }
        case "access":
          break;
      }
    }
    // Docker resolves bind sources again on every start: one swapped for a symlink since create
    // could now lead outside.
    const check = startCheckOf(current, standing);
    const outside =
      check === null ? [] : yield* bindViolations(container.json, check, current.engineSocket);
    if (outside.length > 0) {
      return yield* refuse(
        conn,
        request,
        `Noli: ${container.name} mounts ${outside.join(", ")}, which now leads outside what it may mount, so it wasn't started.`,
      );
    }
    return yield* passTo(conn, request, pathTo(request, "containers", container.id));
  });

  const containerRemove = Effect.fnUntraced(function* (
    session: Session,
    conn: ProxyConnection,
    request: Request,
    ref: string,
  ) {
    const own = yield* ownContainer(session, conn, request, ref, "removing", { composeHint: true });
    if ("missing" in own) return yield* noSuchContainer(conn, request, ref);
    if ("refused" in own) return own.refused;
    if (own.standing.kind === "own" && own.standing.row.keep !== null) {
      return yield* refuse(
        conn,
        request,
        `Noli: container ${own.found.name} is kept; ask the user.`,
      );
    }
    // A revoke from here on keeps it from opening a slot.
    const revokes = yield* revokesWithAccess(session, own);
    if (revokes === null) return yield* refuse(conn, request, accessEnded(own.found));
    const wantsVolumes = /^(1|true)$/i.test(request.query.get("v") ?? "");
    const query = new URLSearchParams(request.query);
    query.set("v", "false");
    const result = yield* forward(conn, request, {
      path: pathTo(request, "containers", own.found.id),
      query,
    });
    if (result.status !== 204) return outcomeOf(result);
    if (own.standing.kind === "access") {
      yield* openSlot(session, own.found, own.standing.grant, null, revokes);
    }
    if (!wantsVolumes) return outcomeOf(result);
    // Only its anonymous volumes the thread owns and nobody kept; one still in use stays.
    for (const mount of Array.isArray(own.found.json.Mounts)
      ? own.found.json.Mounts.map(record)
      : []) {
      const name = text(mount.Name);
      if (mount.Type !== "volume" || name === "") continue;
      const volume = yield* resolve(session, "volume", name);
      if (volume === null) continue;
      const row = ownerOf(session, "volume", volume);
      if (
        row === null ||
        row.keep !== null ||
        !inScope(session, row.owner) ||
        record(volume.json.Labels)["com.docker.volume.anonymous"] === undefined
      ) {
        continue;
      }
      yield* volumeFiles.removeHelpers(session.docker, name);
      yield* session.docker.send("remove volume", "DELETE", INSPECT_PATHS.volume(name));
    }
    return outcomeOf(result);
  });

  const containerRename = Effect.fnUntraced(function* (
    session: Session,
    conn: ProxyConnection,
    request: Request,
    ref: string,
  ) {
    const renamedTo = request.query.get("name") ?? "";
    if (
      renamedTo !== "" &&
      isRuntimeResource(session.engineId, "container", renamedTo, renamedTo)
    ) {
      return yield* refuse(conn, request, notOwned(`container ${renamedTo}`, null));
    }
    const own = yield* ownContainer(session, conn, request, ref, "renaming", { composeHint: true });
    if ("missing" in own) return yield* noSuchContainer(conn, request, ref);
    if ("refused" in own) return own.refused;
    // A revoke from here on keeps it from opening a slot.
    const revokes = yield* revokesWithAccess(session, own);
    if (revokes === null) return yield* refuse(conn, request, accessEnded(own.found));
    const result = yield* forward(conn, request, {
      path: pathTo(request, "containers", own.found.id),
    });
    if (result.status === 204 && own.standing.kind === "access") {
      yield* openSlot(session, own.found, own.standing.grant, renamedTo, revokes);
    }
    return outcomeOf(result);
  });

  /** A container's start check, decided again from its config now (`update`, network changes). */
  const recheckStartChecked = Effect.fnUntraced(function* (session: Session, containerId: string) {
    const inspect = yield* session.docker.send(
      "inspect container",
      "GET",
      INSPECT_PATHS.container(containerId),
    );
    if (inspect.status !== 200) return;
    const json = record(inspect.body);
    const row = rowOf(session, "container", containerId);
    if (row !== undefined && !row.adopted) {
      yield* resources
        .update(session.engineId, "container", containerId, {
          startChecked: yield* ownStartChecked(
            session,
            json,
            containerId,
            row.owner.kind === "thread" ? row.owner.threadId : null,
          ),
        })
        .pipe(Effect.ignore);
      return;
    }
    const grant = accessRowOf(session, "container", containerId);
    if (grant?.replacementOf != null) {
      yield* resources
        .updateAccess(grant, { startChecked: replacementStartChecked(json) })
        .pipe(Effect.ignore);
    }
  });

  const containerUpdate = Effect.fnUntraced(function* (
    session: Session,
    conn: ProxyConnection,
    request: Request,
    ref: string,
  ) {
    const own = yield* ownContainer(session, conn, request, ref, "updating", { composeHint: true });
    if ("missing" in own) return yield* noSuchContainer(conn, request, ref);
    if ("refused" in own) return own.refused;
    const result = yield* forward(conn, request, {
      path: pathTo(request, "containers", own.found.id),
    });
    // A new restart policy changes whether Docker may start it on its own.
    if (result.status === 200) yield* recheckStartChecked(session, own.found.id);
    return outcomeOf(result);
  });

  const execCreate = Effect.fnUntraced(function* (
    session: Session,
    conn: ProxyConnection,
    request: Request,
    ref: string,
  ) {
    let current = session;
    const own = yield* ownContainer(current, conn, request, ref, "running a command in", {
      allowAncestor: true,
    });
    if ("refused" in own) return own.refused;
    if ("missing" in own) return yield* noSuchContainer(conn, request, ref);
    const read = yield* readJson(conn, request, DockerPolicy.DOCKER_BODY_KEYS.execCreate);
    if ("refused" in read) return read.refused;
    let container = own.found;
    let ancestorApproved: ReadonlyArray<string> = [];
    let waitedBeforeExecPolicy = own.waited;
    if (own.standing.kind === "own") {
      const touched = yield* touchesCheck(
        current,
        conn,
        request,
        container,
        own.standing.row.adopted,
        "running a command in",
      );
      if ("refused" in touched) return touched.refused;
      if (touched.waited) waitedBeforeExecPolicy = true;
    } else if (own.standing.kind === "ancestor") {
      let deps = yield* inspectContainerDependencies(current, container.json, {
        rootId: container.id,
        strict: true,
        collectVolumes: true,
      });
      const foreignRefusal = ancestorForeignDepsRefusal(current, container.name, deps);
      if (foreignRefusal !== null) return yield* refuse(conn, request, foreignRefusal);
      const ancestorPolicy = yield* settle(
        current,
        conn,
        request,
        evaluateExistingContainerTree(current, container, deps),
        `running a command in ancestor container ${container.name}`,
        `container ${container.name}`,
        `${container.id}\u0000ancestor-exec`,
      );
      if ("refused" in ancestorPolicy) return ancestorPolicy.refused;
      ancestorApproved = ancestorPolicy.approved;
      if (ancestorPolicy.waited) {
        waitedBeforeExecPolicy = true;
        current = yield* refreshStandpoint(current);
        const refreshed = yield* lookup(current, "container", container.id);
        if (refreshed === null) return yield* noSuchContainer(conn, request, ref);
        container = refreshed;
        const still = standingOf(current, "container", container);
        if (still.kind === "other") {
          return yield* refuse(conn, request, notOwned(`container ${container.name}`, still.owner));
        }
        if (still.kind === "yours") {
          return yield* refuse(conn, request, accessChanged([targetOf("container", container)]));
        }
        if (still.kind === "ancestor") {
          deps = yield* inspectContainerDependencies(current, container.json, {
            rootId: container.id,
            strict: true,
            collectVolumes: true,
          });
          const stillForeign = ancestorForeignDepsRefusal(current, container.name, deps);
          if (stillForeign !== null) return yield* refuse(conn, request, stillForeign);
        }
      }
      const missing = deps.yours.filter(
        (target) => accessOf(current, target.kind, target) === undefined,
      );
      if (missing.length > 0) {
        const asked = yield* askAccess(
          current,
          conn,
          request,
          missing,
          `running a command in ancestor container ${container.name}, which uses ${listText(missing.map((target) => `your ${target.kind} ${target.name}`))}`,
          `${container.id}\u0000${toJsonText(read.body)}`,
        );
        if ("refused" in asked) return asked.refused;
        waitedBeforeExecPolicy = true;
      }
    }
    if (waitedBeforeExecPolicy) {
      current = yield* refreshStandpoint(current);
      const refreshed = yield* lookup(current, "container", container.id);
      if (refreshed === null) return yield* noSuchContainer(conn, request, ref);
      container = refreshed;
      const still = standingOf(current, "container", container);
      if (still.kind === "other") {
        return yield* refuse(conn, request, notOwned(`container ${container.name}`, still.owner));
      }
      if (still.kind === "yours") {
        return yield* refuse(conn, request, accessChanged([targetOf("container", container)]));
      }
      if (still.kind === "own" && !still.row.adopted) {
        const deps = yield* inspectContainerDependencies(current, container.json, {
          rootId: container.id,
          strict: true,
          collectVolumes: false,
        });
        const expired = expiredAncestorOwnedUsed(current.lineage, current.bound.threadId, deps);
        if (expired.kind === "unavailable") {
          return yield* refuse(conn, request, LINEAGE_UNAVAILABLE);
        }
        if (expired.kind === "expired") {
          return yield* refuse(
            conn,
            request,
            expiredAncestorRefusal(container.name, expired.resources),
          );
        }
      }
      if (still.kind === "ancestor") {
        const deps = yield* inspectContainerDependencies(current, container.json, {
          rootId: container.id,
          strict: true,
          collectVolumes: false,
        });
        const stillForeign = ancestorForeignDepsRefusal(current, container.name, deps);
        if (stillForeign !== null) return yield* refuse(conn, request, stillForeign);
      }
    }
    const settled = yield* settle(
      current,
      conn,
      request,
      policyFor(current.bound.projectId).pipe(
        Effect.map(({ rules }) => DockerPolicy.evaluateExecCreate(read.body, rules)),
      ),
      `running a command in ${container.name}`,
      `container ${container.name}`,
      `${container.id}\u0000${toJsonText(read.body)}`,
    );
    if ("refused" in settled) return settled.refused;
    // Questions may have waited: refresh lineage and live container config before forwarding.
    current = yield* refreshStandpoint(current);
    if (waitedBeforeExecPolicy || settled.waited) {
      const refreshed = yield* lookup(current, "container", container.id);
      if (refreshed === null) return yield* noSuchContainer(conn, request, ref);
      container = refreshed;
    }
    const now = standingOf(current, "container", container);
    switch (now.kind) {
      case "other":
        return yield* refuse(conn, request, notOwned(`container ${container.name}`, now.owner));
      case "yours":
        return yield* refuse(conn, request, accessChanged([targetOf("container", container)]));
      case "own": {
        const deps = yield* inspectContainerDependencies(current, container.json, {
          rootId: container.id,
          strict: true,
          collectVolumes: false,
        });
        if (!now.row.adopted) {
          const expired = expiredAncestorOwnedUsed(current.lineage, current.bound.threadId, deps);
          if (expired.kind === "unavailable") {
            return yield* refuse(conn, request, LINEAGE_UNAVAILABLE);
          }
          if (expired.kind === "expired") {
            return yield* refuse(
              conn,
              request,
              expiredAncestorRefusal(container.name, expired.resources),
            );
          }
        }
        const lost = deps.yours.filter(
          (target) => accessOf(current, target.kind, target) === undefined,
        );
        if (lost.length > 0) return yield* refuse(conn, request, accessChanged(lost));
        break;
      }
      case "ancestor": {
        const deps = yield* inspectContainerDependencies(current, container.json, {
          rootId: container.id,
          strict: true,
          collectVolumes: true,
        });
        const foreignRefusal = ancestorForeignDepsRefusal(current, container.name, deps);
        if (foreignRefusal !== null) return yield* refuse(conn, request, foreignRefusal);
        const lost = deps.yours.filter(
          (target) => accessOf(current, target.kind, target) === undefined,
        );
        if (lost.length > 0) return yield* refuse(conn, request, accessChanged(lost));
        const againAncestor = yield* recheckPolicy(
          current,
          evaluateExistingContainerTree(current, container, deps),
          ancestorApproved,
          `running a command in ancestor container ${container.name}`,
        );
        if ("refusal" in againAncestor) return yield* refuse(conn, request, againAncestor.refusal);
        break;
      }
      case "access":
        break;
    }
    const result = yield* forward(conn, request, {
      path: pathTo(request, "containers", container.id),
      body: Buffer.from(toJsonText(read.body)),
      mode: { kind: "capture" },
    });
    const id = text(record(parseJson(result.body)).Id);
    if (id !== "") {
      const { execs } = current.bound;
      execs.set(id, { containerId: container.id, approved: ancestorApproved });
      // The oldest goes first; an exec not remembered is looked up from Docker instead.
      if (execs.size > EXECS_REMEMBERED) execs.delete(execs.keys().next().value!);
    }
    yield* release(conn);
    return outcomeOf(result);
  });

  const ANCESTOR_EXEC_UNOWNED =
    "Noli: exec instances on an ancestor container can only be accessed by the thread that created them.";

  /** An exec belongs to its container: the scope check is the container's. */
  const execCall = Effect.fnUntraced(function* (
    session: Session,
    conn: ProxyConnection,
    request: Request,
    execId: string,
    mode: ResponseMode,
  ) {
    const remembered = session.bound.execs.get(execId);
    let containerId = remembered?.containerId;
    if (containerId === undefined) {
      const answer = yield* session.docker.send(
        "inspect exec",
        "GET",
        `/exec/${encodeURIComponent(execId)}/json`,
      );
      if (answer.status === 404) {
        return yield* noSuch(conn, request, `No such exec instance: ${execId}`);
      }
      if (answer.status !== 200) {
        return yield* new DockerLookupFailed({
          kind: "exec",
          ref: execId,
          status: answer.status,
          detail: text(record(answer.body).message),
        });
      }
      containerId = text(record(answer.body).ContainerID);
    }
    if (mode.kind !== "hijack") {
      const own = yield* ownContainer(session, conn, request, containerId, "running a command in", {
        allowAncestor: true,
      });
      if ("refused" in own) return own.refused;
      if (!("missing" in own) && own.standing.kind === "ancestor" && remembered === undefined) {
        return yield* refuse(conn, request, ANCESTOR_EXEC_UNOWNED);
      }
      return yield* pass(conn, request, mode);
    }
    const found = yield* lookup(session, "container", containerId);
    if (found === null) return yield* pass(conn, request, mode);
    // Register in bound.streams BEFORE refreshing lineage and forwarding so reactive teardown
    // cannot miss an in-flight exec start if delegation expires concurrently.
    return yield* streaming(
      session,
      conn,
      found.id,
      false,
      Effect.gen(function* () {
        let current = yield* refreshStandpoint(session);
        const initial = standingOf(current, "container", found);
        if (initial.kind === "ancestor" && remembered === undefined) {
          return yield* refuse(conn, request, ANCESTOR_EXEC_UNOWNED);
        }
        const own = yield* ownContainer(current, conn, request, found.id, "running a command in", {
          allowAncestor: true,
        });
        if ("refused" in own) return own.refused;
        if ("missing" in own) return yield* pass(conn, request, mode);
        let container = own.found;
        if (own.waited) {
          current = yield* refreshStandpoint(current);
          const refreshed = yield* lookup(current, "container", container.id);
          if (refreshed === null) return yield* pass(conn, request, mode);
          container = refreshed;
        }
        const now = standingOf(current, "container", container);
        switch (now.kind) {
          case "other":
            return yield* refuse(conn, request, notOwned(`container ${container.name}`, now.owner));
          case "yours":
            return yield* refuse(conn, request, accessChanged([targetOf("container", container)]));
          case "own": {
            const deps = yield* inspectContainerDependencies(current, container.json, {
              rootId: container.id,
              strict: true,
              collectVolumes: false,
            });
            if (!now.row.adopted) {
              const expired = expiredAncestorOwnedUsed(
                current.lineage,
                current.bound.threadId,
                deps,
              );
              if (expired.kind === "unavailable") {
                return yield* refuse(conn, request, LINEAGE_UNAVAILABLE);
              }
              if (expired.kind === "expired") {
                return yield* refuse(
                  conn,
                  request,
                  expiredAncestorRefusal(container.name, expired.resources),
                );
              }
            }
            const lost = deps.yours.filter(
              (target) => accessOf(current, target.kind, target) === undefined,
            );
            if (lost.length > 0) return yield* refuse(conn, request, accessChanged(lost));
            break;
          }
          case "ancestor": {
            if (remembered === undefined)
              return yield* refuse(conn, request, ANCESTOR_EXEC_UNOWNED);
            const deps = yield* inspectContainerDependencies(current, container.json, {
              rootId: container.id,
              strict: true,
              collectVolumes: true,
            });
            const foreignRefusal = ancestorForeignDepsRefusal(current, container.name, deps);
            if (foreignRefusal !== null) return yield* refuse(conn, request, foreignRefusal);
            const lost = deps.yours.filter(
              (target) => accessOf(current, target.kind, target) === undefined,
            );
            if (lost.length > 0) return yield* refuse(conn, request, accessChanged(lost));
            const againAncestor = yield* recheckPolicy(
              current,
              evaluateExistingContainerTree(current, container, deps),
              remembered.approved,
              `running a command in ancestor container ${container.name}`,
            );
            if ("refusal" in againAncestor) {
              return yield* refuse(conn, request, againAncestor.refusal);
            }
            break;
          }
          case "access":
            break;
        }
        return yield* pass(conn, request, mode);
      }),
    );
  });

  /** Inspect a network or volume: Docker's own 404 lets compose create it; another's is named. */
  const networkOrVolume = Effect.fnUntraced(function* (
    session: Session,
    conn: ProxyConnection,
    request: Request,
    kind: "network" | "volume",
    ref: string,
    write: boolean,
  ) {
    const found = yield* lookup(session, kind, ref);
    if (found === null) {
      return yield* noSuch(
        conn,
        request,
        kind === "network" ? `network ${ref} not found` : `get ${ref}: no such volume`,
      );
    }
    // A volume's name is its ID; a network's name or prefix could name another by now.
    const passOn = () =>
      kind === "network"
        ? passTo(conn, request, pathTo(request, "networks", found.id))
        : pass(conn, request);
    if (kind === "network" && isBuiltIn(found)) {
      return write
        ? yield* refuse(conn, request, notOwned(`network ${found.name}`, null))
        : yield* pass(conn, request);
    }
    const standing = standingOf(session, kind, found);
    const removing = write && request.head.method === "DELETE";
    switch (standing.kind) {
      case "other":
        return yield* refuse(conn, request, notOwned(`${kind} ${found.name}`, standing.owner));
      case "ancestor":
        if (write) {
          return yield* refuse(
            conn,
            request,
            ancestorWriteRefusal(`${kind} ${found.name}`, "remove", true),
          );
        }
        return yield* passOn();
      case "own":
        if (removing && standing.row.keep !== null) {
          return yield* refuse(conn, request, `Noli: ${kind} ${found.name} is kept; ask the user.`);
        }
        if (removing && kind === "volume")
          yield* volumeFiles.removeHelpers(session.docker, found.name);
        return yield* passOn();
      case "access":
        if (removing && kind === "volume") {
          const asked = yield* askRemoveVolume(session, conn, request, found);
          if ("refused" in asked) return asked.refused;
          yield* volumeFiles.removeHelpers(session.docker, found.name);
        }
        return yield* passOn();
      case "yours":
        if (removing && kind === "volume") {
          const asked = yield* askRemoveVolume(session, conn, request, found);
          if ("refused" in asked) return asked.refused;
          yield* volumeFiles.removeHelpers(session.docker, found.name);
          return yield* passOn();
        }
        // Inspecting one of yours needs no access; removing it does.
        if (write) {
          const asked = yield* askAccess(
            session,
            conn,
            request,
            [targetOf(kind, found)],
            `removing your ${kind} ${found.name}`,
          );
          if ("refused" in asked) return asked.refused;
        }
        return yield* passOn();
    }
  });

  const networkConnect = Effect.fnUntraced(function* (
    session: Session,
    conn: ProxyConnection,
    request: Request,
    ref: string,
  ) {
    const read = yield* readJson(conn, request, DockerPolicy.DOCKER_BODY_KEYS.networkConnect);
    if ("refused" in read) return read.refused;
    const connecting = request.path.endsWith("/connect");
    const verb = connecting ? "connect" : "disconnect";
    const prep = connecting ? "to" : "from";
    const network = yield* lookup(session, "network", ref);
    if (network === null) return yield* noSuch(conn, request, `network ${ref} not found`);
    const networkBuiltIn = isBuiltIn(network);
    const containerRef = text(read.body.Container);
    const containerFound =
      containerRef === "" ? null : yield* lookup(session, "container", containerRef);

    // Validate both network and container standings BEFORE any askAccess prompt so disallowed
    // combinations are refused without asking or granting access.
    const validatePair = (ctx: Session) => {
      const netStanding = networkBuiltIn ? null : standingOf(ctx, "network", network);
      const containerStanding =
        containerFound === null ? null : standingOf(ctx, "container", containerFound);
      if (netStanding?.kind === "other") {
        return { refusal: notOwned(`network ${network.name}`, netStanding.owner) } as const;
      }
      if (containerStanding?.kind === "other") {
        return {
          refusal: notOwned(`container ${containerFound!.name}`, containerStanding.owner),
        } as const;
      }
      if (containerStanding?.kind === "ancestor") {
        return {
          refusal: ancestorWriteRefusal(
            `container ${containerFound!.name}`,
            `${verb} a network ${prep}`,
          ),
        } as const;
      }
      if (netStanding?.kind === "ancestor") {
        if (containerRef === "") {
          return {
            refusal: ancestorWriteRefusal(
              `network ${network.name}`,
              `${verb} an unnamed container ${prep}`,
            ),
          } as const;
        }
        if (containerFound === null) {
          return { notFound: `No such container: ${containerRef}` } as const;
        }
        if (containerStanding!.kind !== "own") {
          return {
            refusal: ancestorWriteRefusal(
              `network ${network.name}`,
              `${verb} container ${containerFound.name} ${prep}`,
            ),
          } as const;
        }
      }
      const targets: Array<AccessTarget> = [];
      if (netStanding?.kind === "yours") targets.push(targetOf("network", network));
      if (containerStanding?.kind === "yours") targets.push(targetOf("container", containerFound!));
      return { targets } as const;
    };

    let current = session;
    const initial = validatePair(current);
    if ("notFound" in initial) return yield* noSuch(conn, request, initial.notFound);
    if ("refusal" in initial) return yield* refuse(conn, request, initial.refusal);
    if (initial.targets.length > 0) {
      const asked = yield* askAccess(
        current,
        conn,
        request,
        initial.targets,
        `${connecting ? "connecting" : "disconnecting"} ${listText(initial.targets.map((target) => `your ${target.kind} ${target.name}`))}`,
        toJsonText(read.body),
      );
      if ("refused" in asked) return asked.refused;
      current = yield* refreshStandpoint(current);
      const again = validatePair(current);
      if ("notFound" in again) return yield* noSuch(conn, request, again.notFound);
      if ("refusal" in again) return yield* refuse(conn, request, again.refusal);
      if (again.targets.length > 0) {
        return yield* refuse(conn, request, accessChanged(again.targets));
      }
    }
    const containerId = containerFound?.id ?? null;
    // By ID: the names checked could name others by now. A force disconnect on an own/user network
    // may name a gone container; ancestor networks rejected missing containers above.
    const result = yield* forward(conn, request, {
      path: pathTo(request, "networks", network.id),
      body: Buffer.from(
        toJsonText(containerId === null ? read.body : { ...read.body, Container: containerId }),
      ),
    });
    // Joining or leaving a network of yours or an ancestor's changes whether its starts are checked.
    if (result.status === 200 && containerId !== null) {
      yield* recheckStartChecked(current, containerId);
    }
    return outcomeOf(result);
  });

  /** Once a passed `Solve` is built: its image's row, then its names by the tag rule. */
  const finishSolve = Effect.fnUntraced(function* (
    thread: BoundThread,
    imageExporter: boolean,
    names: ReadonlyArray<string>,
    asked: ReadonlyArray<string>,
    before: ReadonlySet<string>,
    response: Readonly<Record<string, string>>,
  ) {
    const passed = {
      kind: "pass",
      add: asked.length > 0 ? { "image.name": asked.join(",") } : {},
    } as const;
    const refused = (message: string) => ({ kind: "refuse", message }) as const;
    if (!imageExporter) return passed;
    const session = yield* sessionFor(thread);
    if (session === null) {
      return names.length > 0
        ? refused(
            "Noli: the build finished, but the engine stopped answering before it was tagged.",
          )
        : passed;
    }
    if (typeof session === "string") return names.length > 0 ? refused(session) : passed;
    // The image store's ID: the config digest with the classic store, the index's with containerd.
    let image: Resolved | null = null;
    for (const digest of [
      response["containerimage.config.digest"],
      response["containerimage.digest"],
    ]) {
      if (image === null && digest !== undefined && digest !== "") {
        image = yield* resolve(session, "image", digest);
      }
    }
    if (image === null) {
      return names.length > 0
        ? refused(`Noli: the build finished, but its image couldn't be found to tag it.`)
        : passed;
    }
    yield* claimImage(session, image.id, before.has(image.id), []);
    for (const name of names) {
      const refusal = yield* applyTag(session, image.id, name);
      if (refusal !== null) return refused(refusal);
    }
    return passed;
  });

  /** A BuildKit `Solve`, checked like `build`: its outputs, its names and its entitlements. */
  const checkSolve = Effect.fnUntraced(function* (
    thread: BoundThread,
    solve: DockerBuildKit.BuildKitSolve,
    message: Buffer,
  ) {
    const refused = (text: string) => ({ kind: "refuse", message: text }) as const;
    const outputs = DockerBuildKit.solveOutputRefusal(solve);
    if (outputs !== null) return refused(outputs);
    const asked = DockerBuildKit.solveImageNames(solve);
    const names: Array<string> = [];
    for (const raw of asked) {
      const name = tagName(raw);
      if (name === null || name.includes("@")) {
        return refused(`Noli: ${raw} isn't a tag a build can apply.`);
      }
      names.push(name);
    }
    const session = yield* sessionFor(thread);
    if (session === null) return refused("Noli: the Docker engine isn't answering.");
    if (typeof session === "string") return refused(session);
    const decided = yield* decide(
      session,
      policyFor(thread.projectId).pipe(
        Effect.map(({ rules }) =>
          DockerPolicy.evaluateSolveEntitlements(solve.entitlements, rules),
        ),
      ),
      {
        operation: "this build",
        resource: "build",
        key: `solve\u0000${sha256(DockerBuildKit.solveIdentity(solve))}`,
      },
    );
    if ("refusal" in decided) return refused(decided.refusal);
    const before = imageIdsNow(session);
    const imageExporter = DockerBuildKit.solveHasImageExporter(solve);
    return {
      kind: "pass",
      // Names come off: Noli applies them itself once the build ends, by the tag rule.
      message: names.length > 0 ? DockerBuildKit.solveWithoutImageNames(message) : message,
      finish: (response: Readonly<Record<string, string>>) =>
        runPromise(finishSolve(thread, imageExporter, names, asked, before, response)),
    } as const;
  });

  /** BuildKit's `/grpc`: never piped unread; Noli speaks HTTP/2 to both sides. */
  const grpc = (session: Session, conn: ProxyConnection, request: Request) =>
    pass(conn, request, {
      kind: "upgrade",
      relay: (client, engine) =>
        DockerBuildKit.relayGrpc(client, engine, {
          threadId: session.bound.threadId,
          state: buildkit,
          checkSolve: (solve, message, signal) =>
            runPromise(
              checkSolve(session.bound, solve, message).pipe(
                Effect.tapCause((cause) =>
                  Effect.logWarning("Could not check a BuildKit build.", cause),
                ),
              ),
              { signal },
            ),
        }),
    });

  /** BuildKit's `/session` (files, secrets, credentials from the client): piped as bytes. */
  const buildSession = Effect.fnUntraced(function* (
    session: Session,
    conn: ProxyConnection,
    request: Request,
  ) {
    const id =
      request.head.headers.find(
        ([name]) => name.toLowerCase() === "x-docker-expose-session-uuid",
      )?.[1] ?? "";
    if (id === "") return yield* refuse(conn, request, "Noli: a BuildKit session needs its ID.");
    const close = () => conn.destroy();
    const refusal = buildkit.openSession(session.bound.threadId, id, close);
    if (refusal !== null) return yield* refuse(conn, request, refusal);
    return yield* pass(conn, request, { kind: "hijack" }).pipe(
      Effect.ensuring(Effect.sync(() => buildkit.closeSession(id, close))),
    );
  });

  const CONTAINER_READS: Readonly<Record<string, string>> = {
    json: "inspecting",
    logs: "reading the logs of",
    top: "listing the processes of",
    stats: "reading the stats of",
    changes: "listing the changed files of",
    export: "exporting",
    archive: "copying files from",
  };
  /** Reads that never ask about one of yours; export and archive can carry its secrets, so they do. */
  const UNASKED_READS = new Set(["json", "logs", "top", "stats", "changes"]);
  const CONTAINER_WRITES: Readonly<Record<string, string>> = {
    wait: "waiting on",
    resize: "resizing",
    attach: "attaching to",
    stop: "stopping",
    kill: "killing",
    pause: "pausing",
    unpause: "unpausing",
  };

  const PRUNE =
    "Noli: prune isn't available through this socket; the docker_cleanup tool removes what this thread made.";

  const route = Effect.fnUntraced(function* (
    session: Session,
    conn: ProxyConnection,
    request: Request,
  ) {
    const { method } = request.head;
    const path = request.path;
    const param = (pattern: RegExp) => {
      const match = pattern.exec(path);
      return match === null ? null : decodeURIComponent(match[1]!);
    };
    const is = (verb: string | ReadonlyArray<string>, pattern: RegExp) =>
      (typeof verb === "string" ? verb === method : verb.includes(method)) && pattern.test(path);

    if (/\/prune$/.test(path)) return yield* refuse(conn, request, PRUNE);
    if (is("POST", /^\/grpc$/)) return yield* grpc(session, conn, request);
    if (is("POST", /^\/session$/)) return yield* buildSession(session, conn, request);

    if (is("GET", /^\/containers\/json$/)) {
      return yield* pass(conn, request, {
        kind: "rewrite",
        transform: (body) => reduceList(session, "container", body),
      });
    }
    if (is("GET", /^\/volumes$/)) {
      return yield* pass(conn, request, {
        kind: "rewrite",
        transform: (body) => reduceList(session, "volume", body),
      });
    }
    if (is("GET", /^\/networks$/)) {
      return yield* pass(conn, request, {
        kind: "rewrite",
        transform: (body) => reduceList(session, "network", body),
      });
    }
    if (is("GET", /^\/images\/json$/)) {
      const helperImage = session.helpers.imageId;
      return yield* pass(conn, request, {
        kind: "rewrite",
        transform: (body) => {
          const parsed = parseJson(body);
          return Array.isArray(parsed)
            ? Buffer.from(
                toJsonText(
                  parsed.filter((item) => {
                    const json = record(item);
                    const id = text(json.Id);
                    if (id === helperImage || isRuntimeResource(session.engineId, "image", id)) {
                      return false;
                    }
                    const tags = Array.isArray(json.RepoTags) ? json.RepoTags.map(text) : [];
                    return !tags.some(
                      (tag) =>
                        tag !== "" &&
                        tag !== "<none>:<none>" &&
                        isRuntimeResource(session.engineId, "image", id, tag),
                    );
                  }),
                ),
              )
            : body;
        },
      });
    }
    if (is("GET", /^\/events$/)) {
      return yield* Effect.acquireUseRelease(
        Effect.sync(() => session.bound.eventsStreams.set(conn, null)),
        () =>
          Effect.gen(function* () {
            const current = yield* refreshStandpoint(session);
            session.bound.eventsStreams.set(
              conn,
              current.lineage.kind === "known" ? new Set(current.lineage.active) : new Set(),
            );
            const result = yield* forward(conn, request, {
              mode: {
                kind: "lines",
                filter: (line) => (line.trim() !== "" && eventInScope(current, line) ? line : null),
                streaming: !dockerEventsBounded(request.query),
              },
            });
            // `--until` ends the stream: its end was held for lines the proxy adds, and it adds none.
            if (result.linesOpen) yield* Effect.promise(() => conn.endLines([]));
            return outcomeOf(result);
          }),
        () => Effect.sync(() => session.bound.eventsStreams.delete(conn)),
      );
    }
    if (is("POST", /^\/containers\/create$/)) return yield* containerCreate(session, conn, request);
    if (is("POST", /^\/volumes\/create$/)) return yield* volumeCreate(session, conn, request);
    if (is("POST", /^\/networks\/create$/)) return yield* networkCreate(session, conn, request);
    if (is("POST", /^\/build$/)) return yield* build(session, conn, request);
    if (is("POST", /^\/images\/create$/)) {
      if (request.query.has("fromSrc")) {
        return yield* refuse(
          conn,
          request,
          "Noli: importing images isn't allowed through this socket.",
        );
      }
      return yield* pull(session, conn, request);
    }
    if (is("POST", /^\/images\/load$/)) {
      return yield* refuse(
        conn,
        request,
        "Noli: loading images isn't allowed through this socket: their tags can't be checked first.",
      );
    }
    if (is(["GET", "HEAD"], /^\/images\/.+\/(json|history)$/)) return yield* pass(conn, request);
    // `docker inspect <name>` tries plugins last: a missing name must end in Docker's 404, and a
    // plugin's settings can hold credentials, so none is shown.
    const plugin = is("GET", /^\/plugins\/.+\/json$/) ? param(/^\/plugins\/(.+)\/json$/) : null;
    if (plugin !== null) return yield* noSuch(conn, request, `plugin "${plugin}" not found`);
    const tagged = is("POST", /^\/images\/.+\/tag$/) ? param(/^\/images\/(.+)\/tag$/) : null;
    if (tagged !== null) return yield* imageTag(session, conn, request, tagged);
    const removedImage = is("DELETE", /^\/images\/.+$/) ? param(/^\/images\/(.+)$/) : null;
    if (removedImage !== null) return yield* imageRemove(session, conn, request, removedImage);

    // `GET /containers/json` and `POST /containers/create` were answered above: any other call
    // naming `json` or `create` names a container.
    const container = param(/^\/containers\/([^/]+)(?:\/[^/]+)?$/);
    if (container !== null) {
      const action = path.split("/")[3] ?? "";
      if (method === "DELETE" && action === "") {
        return yield* containerRemove(session, conn, request, container);
      }
      if (method === "POST" && (action === "start" || action === "restart")) {
        return yield* containerStart(session, conn, request, container, `${action}ing`);
      }
      if (method === "POST" && action === "update") {
        return yield* containerUpdate(session, conn, request, container);
      }
      if (method === "POST" && action === "rename") {
        return yield* containerRename(session, conn, request, container);
      }
      if (method === "POST" && action === "exec") {
        return yield* execCreate(session, conn, request, container);
      }
      const operation =
        method === "GET"
          ? CONTAINER_READS[action]
          : method === "HEAD" && action === "archive"
            ? CONTAINER_READS.archive
            : method === "PUT" && action === "archive"
              ? "copying files into"
              : method === "POST"
                ? CONTAINER_WRITES[action]
                : undefined;
      if (operation !== undefined) {
        const isRead = method === "GET" && UNASKED_READS.has(action);
        const allowAncestor =
          (method === "GET" && CONTAINER_READS[action] !== undefined) ||
          (method === "HEAD" && action === "archive") ||
          (method === "POST" && action === "wait");
        const composeHint =
          action === "stop" || action === "kill" || action === "pause" || action === "unpause";
        let current = session;
        const own = yield* ownContainer(current, conn, request, container, operation, {
          read: isRead,
          allowAncestor,
          composeHint,
        });
        if ("refused" in own) return own.refused;
        if ("missing" in own) return yield* noSuchContainer(conn, request, container);
        let containerFound = own.found;
        let waited = own.waited;
        let ancestorApproved: ReadonlyArray<string> = [];
        // Attach, archive and unpause on the thread's own container reach what it uses of yours or ancestors.
        if (
          own.standing.kind === "own" &&
          (action === "attach" || action === "archive" || action === "unpause")
        ) {
          const touched = yield* touchesCheck(
            current,
            conn,
            request,
            containerFound,
            own.standing.row.adopted,
            operation,
          );
          if ("refused" in touched) return touched.refused;
          if (touched.waited) waited = true;
        } else if (
          own.standing.kind === "ancestor" &&
          (action === "archive" || action === "export")
        ) {
          let deps = yield* inspectContainerDependencies(current, containerFound.json, {
            rootId: containerFound.id,
            strict: true,
            collectVolumes: true,
          });
          const foreignRefusal = ancestorForeignDepsRefusal(current, containerFound.name, deps);
          if (foreignRefusal !== null) return yield* refuse(conn, request, foreignRefusal);
          const ancestorPolicy = yield* settle(
            current,
            conn,
            request,
            evaluateExistingContainerTree(current, containerFound, deps),
            `${operation} ancestor container ${containerFound.name}`,
            `container ${containerFound.name}`,
            `${containerFound.id}\u0000ancestor-${action}`,
          );
          if ("refused" in ancestorPolicy) return ancestorPolicy.refused;
          ancestorApproved = ancestorPolicy.approved;
          if (ancestorPolicy.waited) {
            waited = true;
            current = yield* refreshStandpoint(current);
            const refreshed = yield* lookup(current, "container", containerFound.id);
            if (refreshed === null) return yield* noSuchContainer(conn, request, container);
            containerFound = refreshed;
            const still = standingOf(current, "container", containerFound);
            if (still.kind === "other") {
              return yield* refuse(
                conn,
                request,
                notOwned(`container ${containerFound.name}`, still.owner),
              );
            }
            if (still.kind === "yours") {
              return yield* refuse(
                conn,
                request,
                accessChanged([targetOf("container", containerFound)]),
              );
            }
            if (still.kind === "ancestor") {
              deps = yield* inspectContainerDependencies(current, containerFound.json, {
                rootId: containerFound.id,
                strict: true,
                collectVolumes: true,
              });
              const stillForeign = ancestorForeignDepsRefusal(current, containerFound.name, deps);
              if (stillForeign !== null) return yield* refuse(conn, request, stillForeign);
            }
          }
          const missing = deps.yours.filter(
            (target) => accessOf(current, target.kind, target) === undefined,
          );
          if (missing.length > 0) {
            const asked = yield* askAccess(
              current,
              conn,
              request,
              missing,
              `${operation} ancestor container ${containerFound.name}, which uses ${listText(missing.map((target) => `your ${target.kind} ${target.name}`))}`,
            );
            if ("refused" in asked) return asked.refused;
            waited = true;
          }
        }
        const tracked =
          action === "attach" ||
          action === "wait" ||
          (action === "logs" && dockerQueryFlag(request.query, "follow")) ||
          (action === "stats" && dockerQueryFlag(request.query, "stream", true));
        const verifyAndPass = Effect.gen(function* () {
          if (tracked || waited) {
            current = yield* refreshStandpoint(current);
            if (waited) {
              const refreshed = yield* lookup(current, "container", containerFound.id);
              if (refreshed === null) return yield* noSuchContainer(conn, request, container);
              containerFound = refreshed;
            }
            const now = standingOf(current, "container", containerFound);
            switch (now.kind) {
              case "other":
                return yield* refuse(
                  conn,
                  request,
                  notOwned(`container ${containerFound.name}`, now.owner),
                );
              case "yours":
                if (!isRead) {
                  return yield* refuse(
                    conn,
                    request,
                    accessChanged([targetOf("container", containerFound)]),
                  );
                }
                break;
              case "ancestor":
                if (!allowAncestor) {
                  return yield* refuse(
                    conn,
                    request,
                    ancestorWriteRefusal(
                      `container ${containerFound.name}`,
                      operation,
                      composeHint,
                    ),
                  );
                }
                if (action === "archive" || action === "export") {
                  const deps = yield* inspectContainerDependencies(current, containerFound.json, {
                    rootId: containerFound.id,
                    strict: true,
                    collectVolumes: true,
                  });
                  const foreignRefusal = ancestorForeignDepsRefusal(
                    current,
                    containerFound.name,
                    deps,
                  );
                  if (foreignRefusal !== null) return yield* refuse(conn, request, foreignRefusal);
                  const lost = deps.yours.filter(
                    (target) => accessOf(current, target.kind, target) === undefined,
                  );
                  if (lost.length > 0) return yield* refuse(conn, request, accessChanged(lost));
                  const againAncestor = yield* recheckPolicy(
                    current,
                    evaluateExistingContainerTree(current, containerFound, deps),
                    ancestorApproved,
                    `${operation} ancestor container ${containerFound.name}`,
                  );
                  if ("refusal" in againAncestor) {
                    return yield* refuse(conn, request, againAncestor.refusal);
                  }
                } else if (tracked) {
                  const deps = yield* inspectContainerDependencies(current, containerFound.json, {
                    rootId: containerFound.id,
                    strict: true,
                    collectVolumes: false,
                  });
                  const foreignRefusal = ancestorForeignDepsRefusal(
                    current,
                    containerFound.name,
                    deps,
                  );
                  if (foreignRefusal !== null) return yield* refuse(conn, request, foreignRefusal);
                }
                break;
              case "own":
                if (action === "attach" || action === "archive" || action === "unpause") {
                  const deps = yield* inspectContainerDependencies(current, containerFound.json, {
                    rootId: containerFound.id,
                    strict: true,
                    collectVolumes: false,
                  });
                  if (!now.row.adopted) {
                    const expired = expiredAncestorOwnedUsed(
                      current.lineage,
                      current.bound.threadId,
                      deps,
                    );
                    if (expired.kind === "unavailable") {
                      return yield* refuse(conn, request, LINEAGE_UNAVAILABLE);
                    }
                    if (expired.kind === "expired") {
                      return yield* refuse(
                        conn,
                        request,
                        expiredAncestorRefusal(containerFound.name, expired.resources),
                      );
                    }
                  }
                  const lost = deps.yours.filter(
                    (target) => accessOf(current, target.kind, target) === undefined,
                  );
                  if (lost.length > 0) return yield* refuse(conn, request, accessChanged(lost));
                }
                break;
              case "access":
                break;
            }
          }
          return yield* passTo(
            conn,
            request,
            pathTo(request, "containers", containerFound.id),
            action === "attach"
              ? { kind: "hijack" }
              : tracked
                ? { kind: "pass", streaming: true }
                : undefined,
          );
        });
        return yield* tracked
          ? streaming(session, conn, containerFound.id, action !== "attach", verifyAndPass)
          : verifyAndPass;
      }
    }

    const exec = param(/^\/exec\/([^/]+)\/(?:start|resize|json)$/);
    if (exec !== null) {
      const action = path.split("/")[3];
      if ((method === "POST" && action !== "json") || (method === "GET" && action === "json")) {
        return yield* execCall(
          session,
          conn,
          request,
          exec,
          action === "start" ? { kind: "hijack" } : { kind: "pass" },
        );
      }
    }

    const network = param(/^\/networks\/([^/]+)$/);
    if (network !== null && (method === "GET" || method === "DELETE")) {
      return yield* networkOrVolume(
        session,
        conn,
        request,
        "network",
        network,
        method === "DELETE",
      );
    }
    const connected = param(/^\/networks\/([^/]+)\/(?:connect|disconnect)$/);
    if (connected !== null && method === "POST") {
      return yield* networkConnect(session, conn, request, connected);
    }
    const volume = param(/^\/volumes\/([^/]+)$/);
    if (volume !== null && (method === "GET" || method === "DELETE")) {
      return yield* networkOrVolume(session, conn, request, "volume", volume, method === "DELETE");
    }

    return yield* refuse(
      conn,
      request,
      `Noli: ${method} ${path} isn't available through this thread's Docker socket.`,
    );
  });

  const sessionFor = Effect.fnUntraced(function* (thread: BoundThread) {
    const view = yield* inventory.ready.pipe(
      Effect.timeoutOption(ENGINE_WAIT),
      Effect.flatMap((ready) =>
        Option.isSome(ready) ? Effect.succeed(ready.value) : inventory.view,
      ),
    );
    const status = view.state.engine;
    if (status?.status !== "connected") return null;
    const docker = yield* connectionFor(status).pipe(Effect.orElseSucceed(() => null));
    if (docker === null) return null;
    const rows = yield* resources.rows(status.engine.id);
    // Refused, not checked against nothing.
    const access = yield* resources
      .access(status.engine.id)
      .pipe(
        Effect.catch((cause) =>
          Effect.logWarning("Could not read Docker access.", cause).pipe(Effect.as(null)),
        ),
      );
    if (access === null) return ACCESS_UNREAD;
    const { agentProjectScope } = yield* policyFor(thread.projectId);
    const lineage = yield* lineageFor(thread.threadId, thread.isSubagent);
    return {
      docker,
      engineId: status.engine.id,
      product: status.engine.product,
      engineSocket: status.endpoint.socketPath,
      rows,
      view,
      access,
      helpers: yield* resources.helpers(status.engine.id),
      bound: thread,
      projectScope: agentProjectScope,
      isSubagent: thread.isSubagent,
      lineage,
      nowMs: yield* Clock.currentTimeMillis,
    } satisfies Session;
  });

  const handle = Effect.fnUntraced(function* (
    thread: BoundThread,
    conn: ProxyConnection,
    head: RequestHead,
  ) {
    const url = new URL(head.target, "http://docker");
    const prefix = /^\/v\d+(?:\.\d+)?(?=\/)/.exec(url.pathname)?.[0] ?? "";
    const framing = requestFraming(head);
    if (framing === null) {
      yield* Effect.promise(() =>
        conn
          .respond(
            errorResponse(
              400,
              "Noli: the request's Content-Length and Transfer-Encoding headers disagree.",
              true,
            ),
          )
          .catch(() => undefined),
      );
      conn.clientSocket.end();
      return "done" as const;
    }
    const request: Request = {
      head: { ...head, headers: withoutHeaders(head.headers, []) },
      prefix,
      path: url.pathname.slice(prefix.length) || "/",
      query: url.searchParams,
      framing,
      bodyRead: false,
    };
    const method = head.method;
    if (
      ((method === "GET" || method === "HEAD") && request.path === "/_ping") ||
      (method === "GET" && (request.path === "/version" || request.path === "/info"))
    ) {
      // A kept-alive connection asks the engine selected now, as every other call does.
      const engine = (yield* inventory.view).state.engine;
      if (engine?.status !== "connected") {
        // Closed after: a HEAD client doesn't read the body, so the connection can't be reused.
        yield* Effect.promise(() =>
          conn
            .respond(errorResponse(502, "Noli: the Docker engine isn't answering.", true))
            .catch(() => undefined),
        );
        conn.clientSocket.end();
        return "done";
      }
      conn.useEngine(engine.endpoint.socketPath);
      return yield* pass(conn, request);
    }
    const session = yield* sessionFor(thread);
    if (session === null) {
      return yield* respond(conn, request, 502, "Noli: the Docker engine isn't answering.");
    }
    if (typeof session === "string") return yield* respond(conn, request, 502, session);
    conn.useEngine(session.engineSocket);
    return yield* route(session, conn, request).pipe(
      Effect.catchTags({
        DockerLookupFailed: (error) => respond(conn, request, 502, error.message),
      }),
    );
  });

  /** One client connection: requests in order until it ends or is hijacked. */
  const serve = Effect.fn("DockerProxy.serve")(function* (
    thread: BoundThread,
    socket: NodeNet.Socket,
    engineSocket: string,
  ) {
    const conn = new ProxyConnection(
      socket,
      engineSocket,
      windowsHost
        ? (path) => {
            if (dockerCli === null) throw new Error("No Docker CLI to reach the engine through.");
            return DockerDialStdio.dialStdio(dockerCli, env, path);
          }
        : null,
    );
    yield* Effect.gen(function* () {
      for (;;) {
        const head = yield* Effect.tryPromise({
          try: () => conn.nextRequest(),
          catch: (cause) => new DockerProxyConnectionError({ cause }),
        });
        if (head === null) return;
        if ((yield* handle(thread, conn, head)) === "done") return;
      }
    }).pipe(
      Effect.catchCause((cause) => Effect.logDebug("A Docker proxy connection ended.", cause)),
      Effect.ensuring(Effect.sync(() => conn.destroy())),
    );
  });

  const accept = (thread: BoundThread) => (socket: NodeNet.Socket) => {
    socket.on("error", () => socket.destroy());
    const fiber = runFork(
      Effect.gen(function* () {
        const view = yield* inventory.ready.pipe(Effect.timeoutOption(ENGINE_WAIT));
        const status = Option.isSome(view) ? view.value.state.engine : null;
        if (status?.status !== "connected") {
          // Its request was never read, so ending alone could leave the socket half-open.
          socket.end(errorResponse(502, "Noli: the Docker engine isn't answering.", true), () =>
            socket.destroy(),
          );
          return;
        }
        yield* serve(thread, socket, status.endpoint.socketPath);
      }).pipe(
        // Unbound while it waited for the engine: `serve` never took the socket to close it.
        Effect.onInterrupt(() => Effect.sync(() => socket.destroy())),
      ),
    );
    thread.fibers.add(fiber);
    fiber.addObserver(() => thread.fibers.delete(fiber));
  };

  const close = Effect.fn("DockerProxy.close")(function* (thread: BoundThread) {
    // Open connections are interrupted below, so the endpoint's close doesn't wait on them.
    yield* thread.endpoint.close;
    yield* Fiber.interruptAll([...thread.fibers]);
    yield* Scope.close(thread.scope, Exit.void);
  });

  const listen = Effect.fnUntraced(function* (thread: Omit<BoundThread, "endpoint">) {
    const { threadId } = thread;
    // Nobody can connect before the endpoint is open, and it is set by then.
    const whole: { -readonly [Key in keyof BoundThread]: BoundThread[Key] } = {
      ...thread,
      endpoint: { address: "", credentials: {}, close: Effect.void },
    };
    const accepting = accept(whole);
    whole.endpoint = yield* (
      windowsHost
        ? DockerThreadEndpoint.openLoopbackEndpoint(
            NodePath.join(keysDir, sha256(threadId).slice(0, SOCKET_THREAD_HASH)),
            accepting,
          )
        : DockerThreadEndpoint.openUnixEndpoint(socketPath(threadId), accepting)
    ).pipe(Effect.mapError((cause) => new DockerProxyBindError({ threadId, cause })));
    return whole as BoundThread;
  });

  /** The engine as soon as it is listed, or as it stands after a short wait. */
  const engineNow = Effect.scoped(
    inventory.acquire.pipe(
      Effect.andThen(inventory.ready.pipe(Effect.timeoutOption(BIND_ENGINE_WAIT))),
      Effect.flatMap((ready) =>
        Option.isSome(ready) ? Effect.succeed(ready.value) : inventory.view,
      ),
      Effect.map((view) => view.state.engine),
    ),
  );

  const open = Effect.fnUntraced(function* (
    threadId: ThreadId,
    projectId: ProjectId,
    isSubagent: boolean,
    rootThreadId: ThreadId | null,
  ) {
    const scope = yield* Scope.make();
    // The engine is watched while any socket is bound.
    yield* inventory.acquire.pipe(Scope.provide(scope));
    return yield* listen({
      threadId,
      projectId,
      isSubagent,
      rootThreadId,
      scope,
      holders: new Set(),
      fibers: new Set(),
      execs: new Map(),
      slots: new Map(),
      revoked: { count: 0, at: new Map() },
      bookkeeping: Semaphore.makeUnsafe(1),
      streams: new Map(),
      eventsStreams: new Map(),
    }).pipe(Effect.onError(() => Scope.close(scope, Exit.void)));
  });

  const socketsOn = settings.getSettings.pipe(
    Effect.map((current) => current.dockerPolicy.agentSockets),
    Effect.orElseSucceed(() => true),
  );

  let keysClaimed = false;
  /** The folder the threads' keys go in is this user's alone; without that no thread gets one. */
  const claimKeys = Effect.suspend(() =>
    keysClaimed
      ? Effect.succeed(true)
      : DockerThreadEndpoint.claimEndpointFolder(keysDir).pipe(
          Effect.map(() => (keysClaimed = true)),
          Effect.catch((cause) =>
            Effect.logWarning(
              "Could not make the folder for Docker keys private, so threads get no Docker.",
              cause,
            ).pipe(Effect.as(false)),
          ),
        ),
  );

  const outOfReach = (threadId: ThreadId) =>
    approvals
      .notice(
        threadId,
        "Noli: Docker is off for this session, because Noli couldn't open the thread's own guarded way to it. The server's log says why.",
      )
      .pipe(Effect.as(DOCKER_OUT_OF_REACH));

  const hold = Effect.fn("DockerProxy.hold")(function* (threadId: ThreadId, holder: string) {
    if (!(yield* socketsOn)) return null;
    // Waited for outside the lock, so one slow engine doesn't hold up other threads' sessions.
    const engineStatus = yield* engineNow;
    // Sessions and terminals read their environment once, so an engine still starting (or not
    // listed yet) gets the socket too: its requests wait for the engine, then answer a 502.
    if (engineStatus?.status === "none") return null;
    const thread = yield* threadRoots(threadId);
    // Terminals that belong to no thread (sign-in terminals) get no socket.
    if (thread === null) return null;
    // Outside the lock too: it runs Windows' own tools.
    if (windowsHost && !(yield* claimKeys)) return yield* outOfReach(threadId);
    const endpoint = yield* binding
      .withPermit(
        Effect.gen(function* () {
          // Read again under the lock: turning the setting off unbinds under it.
          if (!(yield* socketsOn)) return null;
          const opened =
            bound.get(threadId) ??
            (yield* open(threadId, thread.projectId, thread.isSubagent, thread.rootThreadId));
          bound.set(threadId, opened);
          opened.holders.add(holder);
          return opened.endpoint;
        }),
      )
      .pipe(
        Effect.catchTags({
          DockerProxyBindError: (error) =>
            Effect.logWarning("Could not open a thread's Docker socket.", error).pipe(
              // The next hold makes the folder again, in case it was removed.
              Effect.tap(() => Effect.sync(() => (keysClaimed = false))),
              Effect.as("failed" as const),
            ),
        }),
      );
    if (endpoint === "failed") return windowsHost ? yield* outOfReach(threadId) : null;
    if (endpoint === null) return null;
    return {
      socketPath: endpoint.address,
      environment: windowsHost
        ? dockerAgentWindowsEnvironment(endpoint)
        : dockerAgentEnvironment(
            engineStatus?.status === "connected" ? engineStatus.engine.product : "unknown",
            endpoint.address,
          ),
    } satisfies DockerProxyBinding;
  });

  /** With the lock held: the socket goes, then the thread's held requests are cancelled. */
  const closeBound = Effect.fnUntraced(function* (thread: BoundThread) {
    bound.delete(thread.threadId);
    thread.holders.clear();
    yield* close(thread);
    yield* approvals.closeThread(thread.threadId);
  });

  const releaseHolder = Effect.fn("DockerProxy.release")(
    function* (threadId: ThreadId, holder: string) {
      const thread = bound.get(threadId);
      if (thread === undefined || !thread.holders.delete(holder) || thread.holders.size > 0) {
        return;
      }
      yield* closeBound(thread);
    },
    (effect) => binding.withPermit(effect),
  );

  const unbindLocked = Effect.fn("DockerProxy.unbind")(
    function* (threadId: ThreadId) {
      const thread = bound.get(threadId);
      if (thread !== undefined) yield* closeBound(thread);
    },
    (effect) => binding.withPermit(effect),
  );

  /** Archive and delete unbind; a deleted thread's access ends too (rebuilt services stay checked). */
  const unbind = Effect.fnUntraced(function* (threadId: ThreadId) {
    yield* unbindLocked(threadId);
    if ((yield* threadRoots(threadId)) !== null) return;
    yield* resources
      .endAccess(threadId)
      .pipe(
        Effect.catch((cause) =>
          Effect.logWarning("Could not end a deleted thread's Docker access.", cause),
        ),
      );
  });

  yield* Effect.addFinalizer(() =>
    Effect.forEach([...bound.values()], close, { discard: true }).pipe(
      Effect.andThen(Effect.sync(() => bound.clear())),
    ),
  );

  // Turning "Give agents a Docker socket" off closes every thread's socket, not only new binds;
  // turned on again, the next session or terminal binds.
  const changes = yield* settings.subscribeChanges;
  yield* changes.pipe(
    Stream.map((next) => next.dockerPolicy.agentSockets),
    Stream.changes,
    Stream.filter((on) => !on),
    // Listed under the lock: a hold that read the setting before it changed has bound by then.
    Stream.runForEach(() =>
      binding.withPermit(
        Effect.suspend(() => Effect.forEach([...bound.values()], closeBound, { discard: true })),
      ),
    ),
    Effect.forkScoped,
  );

  /**
   * The watcher saw a container with `start_checked` start. Its bind sources are checked again,
   * and a thread's own container that uses something of yours needs that access still; one that
   * fails is stopped and reported.
   */
  const recheckStart = Effect.fnUntraced(function* (start: {
    readonly engineId: string;
    readonly id: string;
  }) {
    const view = yield* inventory.view;
    const status = view.state.engine;
    if (status?.status !== "connected" || status.engine.id !== start.engineId) return;
    const rows = yield* resources.rows(start.engineId);
    const access = yield* resources.access(start.engineId);
    const row = rows.get(DockerResources.dockerRowKey("container", start.id));
    const grants = [
      ...(access.get(DockerResources.dockerRowKey("container", start.id))?.values() ?? []),
    ].filter((grant) => grant.startChecked);
    if (row?.startChecked !== true && grants.length === 0) return;
    const docker = yield* connectionFor(status);
    const inspect = yield* docker.send(
      "inspect container",
      "GET",
      INSPECT_PATHS.container(start.id),
    );
    if (inspect.status !== 200) return;
    const json = record(inspect.body);
    const engineSocket = status.endpoint.socketPath;
    const containerName = text(json.Name).replace(/^\//, "");
    let reason: string | null = null;
    let notify: ThreadId | null = null;
    let notice: DockerProxyNotice | null = null;
    if (row?.startChecked === true) {
      notify = row.owner.kind === "thread" ? row.owner.threadId : null;
      const outside = yield* bindViolations(json, rowCheck(row), engineSocket);
      if (outside.length > 0) {
        reason = `it mounts ${outside.join(", ")}, which now leads outside what it may mount`;
        notice = {
          kind: "stoppedForBind",
          owner: row.owner,
          containerId: start.id,
          containerName,
          sources: outside,
        };
      } else if (row.owner.kind === "thread") {
        const threadId = row.owner.threadId;
        const deps = yield* inspectContainerDependencies({ docker, rows, view }, json, {
          rootId: start.id,
          strict: true,
          collectVolumes: false,
        }).pipe(
          Effect.catchTags({
            DockerLookupFailed: (error) =>
              Effect.logWarning(
                "Could not inspect a container's dependencies during start recheck; leaving it running.",
                error,
              ).pipe(Effect.as(null)),
          }),
        );
        if (deps === null) return;
        const missing = deps.yours.filter(
          (target) => accessIn(access, threadId, target.kind, target) === undefined,
        );
        if (missing.length > 0) {
          reason = `it uses ${listText(missing.map((target) => `your ${target.kind} ${target.name}`))}, which this thread no longer has access to`;
          notice = {
            kind: "stoppedForAccess",
            owner: row.owner,
            containerId: start.id,
            containerName,
            resources: missing.map((target) => `${target.kind} ${target.name}`),
          };
        } else if (
          !row.adopted &&
          deps.owned.some(
            (dep) => dep.row.owner.kind === "thread" && dep.row.owner.threadId !== threadId,
          )
        ) {
          const lineage = yield* projections.listDelegationAncestors(threadId).pipe(
            Effect.map(ancestorsToLineage),
            Effect.catch((cause) =>
              Effect.logWarning(
                "Could not read delegation lineage during start recheck; leaving container running.",
                cause,
              ).pipe(Effect.as(null)),
            ),
          );
          if (lineage === null) return;
          const expired = expiredAncestorOwnedUsed(lineage, threadId, deps);
          if (expired.kind === "expired") {
            reason = `it uses ${listText(expired.resources)} from an ancestor thread whose delegation is no longer active`;
            notice = {
              kind: "stoppedForAccess",
              owner: row.owner,
              containerId: start.id,
              containerName,
              resources: expired.resources,
            };
          }
        }
      }
    } else {
      for (const grant of grants) {
        const outside = yield* bindViolations(json, accessCheck(grant), engineSocket);
        if (outside.length === 0) continue;
        notify = grant.threadId;
        reason = `it mounts ${outside.join(", ")}, which now leads outside what it may mount`;
        notice = {
          kind: "stoppedForBind",
          owner: { kind: "user" },
          containerId: start.id,
          containerName,
          sources: outside,
        };
        break;
      }
    }
    if (reason === null || notice === null) return;
    yield* docker.send("stop container", "POST", `/containers/${start.id}/stop`);
    yield* Effect.logWarning("Stopped a Docker container that started outside its checks.", {
      containerId: start.id,
      kind: notice.kind,
    });
    yield* PubSub.publish(notices, notice);
    if (notify !== null) {
      yield* approvals.notice(notify, `Stopped container ${containerName}: ${reason}.`);
    }
  });

  /** After a full listing, each start check kept in a row is decided again from Docker. */
  const recomputeStartChecks = Effect.fnUntraced(function* (engineId: string) {
    const view = yield* inventory.view;
    const status = view.state.engine;
    if (status?.status !== "connected" || status.engine.id !== engineId) return;
    const docker = yield* connectionFor(status);
    const rows = yield* resources.rows(engineId);
    const access = yield* resources.access(engineId);
    const owned = [...rows.values()].filter((row) => row.kind === "container" && !row.adopted);
    const rebuilt = [...access.values()].flatMap((grants) =>
      [...grants.values()].filter(
        (grant) => grant.kind === "container" && grant.replacementOf !== null,
      ),
    );
    const inspectOf = (id: string) =>
      docker
        .send("inspect container", "GET", INSPECT_PATHS.container(id))
        .pipe(Effect.map((answer) => (answer.status === 200 ? record(answer.body) : null)));
    yield* Effect.forEach(
      owned,
      (row) =>
        inspectOf(row.dockerId).pipe(
          Effect.flatMap((json) => {
            if (json === null) return Effect.void;
            return ownStartChecked(
              { docker, rows, view },
              json,
              row.dockerId,
              row.owner.kind === "thread" ? row.owner.threadId : null,
            ).pipe(
              Effect.flatMap((startChecked) =>
                startChecked === row.startChecked
                  ? Effect.void
                  : resources.update(engineId, "container", row.dockerId, { startChecked }),
              ),
            );
          }),
        ),
      { concurrency: 4, discard: true },
    );
    yield* Effect.forEach(
      rebuilt,
      (grant) =>
        inspectOf(grant.dockerId).pipe(
          Effect.flatMap((json) => {
            if (json === null) return Effect.void;
            const startChecked = replacementStartChecked(json);
            return startChecked === grant.startChecked
              ? Effect.void
              : resources.updateAccess(grant, { startChecked });
          }),
        ),
      { concurrency: 4, discard: true },
    );
  });

  yield* inventory.reconciled.pipe(
    Stream.runForEach((engineId) =>
      resources.flushAccess.pipe(
        // Access changes an earlier failed write left pending get their retry here.
        Effect.catch((cause) =>
          Effect.logWarning("Could not record earlier Docker access changes.", cause),
        ),
        Effect.andThen(recomputeStartChecks(engineId)),
        Effect.catchCause((cause) =>
          Effect.logWarning("Could not recheck Docker start checks after a listing.", cause),
        ),
      ),
    ),
    Effect.forkScoped,
  );

  /** The connected engine and its rows; the inventory must be held by the caller's scope. */
  const engineState = Effect.fn("DockerProxy.engineState")(function* () {
    yield* inventory.acquire;
    const view = yield* inventory.ready.pipe(
      Effect.timeoutOption(ENGINE_WAIT),
      Effect.flatMap((ready) =>
        Option.isSome(ready) ? Effect.succeed(ready.value) : inventory.view,
      ),
    );
    const status = view.state.engine;
    if (status?.status !== "connected") {
      return yield* new DockerEngineUnavailable({
        endpoint: status?.status === "unavailable" ? status.endpoint.socketPath : null,
      });
    }
    const docker = yield* connectionFor(status).pipe(
      Effect.catch((cause) =>
        Effect.logWarning("Could not connect to the Docker engine.", cause).pipe(
          Effect.andThen(
            Effect.fail(new DockerEngineUnavailable({ endpoint: status.endpoint.socketPath })),
          ),
        ),
      ),
    );
    return {
      view,
      docker,
      engineId: status.engine.id,
      engineSocket: status.endpoint.socketPath,
      rows: yield* resources.rows(status.engine.id),
      access: yield* resources.access(status.engine.id).pipe(
        Effect.tapError((cause) => Effect.logWarning("Could not read Docker access.", cause)),
        Effect.mapError(() => new DockerActionRefused({ reason: ACCESS_UNREAD })),
      ),
      helpers: yield* resources.helpers(status.engine.id),
    };
  });
  type EngineState = Effect.Success<ReturnType<typeof engineState>>;

  const unrecorded = (cause: unknown) =>
    Effect.logWarning("Could not record a Docker ownership change.", cause).pipe(
      Effect.andThen(
        Effect.fail(new DockerActionRefused({ reason: "Noli could not record that change." })),
      ),
    );

  /** What a target names now: one resource, or a compose project's (not images). */
  const targetEntries = (state: EngineState, target: DockerAdoptTarget) => {
    if (target.type === "resource") {
      const entry = state.view.entries.get(DockerInventory.dockerEntryKey(target.kind, target.id));
      return entry === undefined ? [] : [entry];
    }
    const found: Array<DockerInventory.DockerEntry> = [];
    for (const entry of state.view.entries.values()) {
      if (entry.kind !== "image" && entry.composeProject === target.project) found.push(entry);
    }
    return found;
  };

  /** The resources of yours an adopt moves; a single one that isn't yours is refused. */
  const adoptable = Effect.fnUntraced(function* (state: EngineState, target: DockerAdoptTarget) {
    const entries = targetEntries(state, target);
    if (
      target.type === "resource" &&
      entries[0] !== undefined &&
      entries[0].owner.kind !== "user"
    ) {
      return yield* new DockerNotOwned({
        resource: `${entries[0].kind} ${entries[0].name}`,
        owner: entries[0].owner,
      });
    }
    const mine = entries.filter((entry) => entry.owner.kind === "user");
    if (mine.length === 0) {
      return yield* new DockerActionRefused({ reason: "Nothing of yours is there to adopt." });
    }
    return mine;
  });

  const adoptOwner = Effect.fnUntraced(function* (to: DockerAdoptInput["to"]) {
    if (to.kind === "thread") {
      const thread = yield* threadRoots(to.threadId);
      if (thread === null) {
        return yield* new DockerActionRefused({ reason: "That thread isn't on this machine." });
      }
      return {
        kind: "thread",
        threadId: to.threadId,
        projectId: thread.projectId,
      } satisfies DockerResources.DockerRowOwner;
    }
    const project = yield* projects
      .get(to.projectId)
      .pipe(Effect.orElseSucceed(() => Option.none()));
    if (Option.isNone(project)) {
      return yield* new DockerActionRefused({ reason: "That project isn't on this machine." });
    }
    return { kind: "project", projectId: to.projectId } satisfies DockerResources.DockerRowOwner;
  });

  const previewAdopt = Effect.fn("DockerProxy.previewAdopt")(function* (input: DockerAdoptInput) {
    const state = yield* engineState();
    const items = yield* adoptable(state, input.target);
    const owner = yield* adoptOwner(input.to);
    return {
      items: yield* describeBreaks(
        {
          threadId: owner.kind === "thread" ? owner.threadId : null,
          projectId: owner.projectId,
        },
        state.docker,
        state.engineSocket,
        items,
      ),
    } satisfies DockerAdoptPreview;
  }, Effect.scoped);

  const adopt = Effect.fn("DockerProxy.adopt")(function* (input: DockerAdoptInput) {
    const state = yield* engineState();
    const items = yield* adoptable(state, input.target);
    const owner = yield* adoptOwner(input.to);
    const now = yield* Clock.currentTimeMillis;
    for (const entry of items) {
      // Adopted containers never passed the proxy's policy, so their starts aren't checked.
      yield* resources
        .record({
          engineId: state.engineId,
          kind: entry.kind,
          dockerId: entry.id,
          createdAtMs: entry.createdAtMs,
          owner,
          origin: "agent",
          adopted: true,
          shared: false,
          keep: null,
          stoppedBy: null,
          removeAfterMs: null,
          tags: entry.kind === "image" ? (entry.tags ?? []) : [],
          startChecked: false,
          bindRoots: [],
          intermediates: [],
          updatedAtMs: now,
        })
        .pipe(Effect.catch(unrecorded));
    }
    // Owned now, so no longer anyone's access to yours.
    yield* resources
      .removeAccess(
        state.engineId,
        items.flatMap((entry) =>
          entry.kind === "image" ? [] : [{ kind: entry.kind, dockerId: entry.id }],
        ),
      )
      .pipe(Effect.catch(unrecorded));
  }, Effect.scoped);

  const releaseAdopted = Effect.fn("DockerProxy.releaseAdopted")(function* (
    target: DockerAdoptTarget,
  ) {
    const state = yield* engineState();
    const adopted = targetEntries(state, target).flatMap((entry) => {
      const row = state.rows.get(DockerResources.dockerRowKey(entry.kind, entry.id));
      return row?.adopted === true ? [row] : [];
    });
    if (adopted.length === 0) {
      return yield* new DockerActionRefused({
        reason: "Only adopted resources go back to Yours.",
      });
    }
    yield* resources
      .remove(
        state.engineId,
        adopted.map((row) => ({ kind: row.kind, dockerId: row.dockerId })),
      )
      .pipe(Effect.catch(unrecorded));
  }, Effect.scoped);

  /** `docker run --rm` and its anonymous volumes remove themselves, so they can't be kept. */
  const removesItself = Effect.fnUntraced(function* (
    state: EngineState,
    kind: DockerResourceKind,
    id: string,
  ) {
    const autoRemove = (containerId: string) =>
      state.docker
        .send("inspect container", "GET", INSPECT_PATHS.container(containerId))
        .pipe(
          Effect.map(
            (answer) =>
              answer.status === 200 && record(record(answer.body).HostConfig).AutoRemove === true,
          ),
        );
    if (kind === "container") return yield* autoRemove(id);
    if (kind !== "volume") return false;
    const volume = yield* state.docker.send("inspect volume", "GET", INSPECT_PATHS.volume(id));
    if (record(record(volume.body).Labels)["com.docker.volume.anonymous"] === undefined) {
      return false;
    }
    const users = [...state.view.entries.values()].filter(
      (entry) => entry.kind === "container" && entry.mounts?.includes(id) === true,
    );
    for (const user of users) if (yield* autoRemove(user.id)) return true;
    return false;
  });

  const setKeep = Effect.fn("DockerProxy.setKeep")(function* (
    input: DockerSetKeepInput,
    actor: DockerActor,
  ) {
    const state = yield* engineState();
    // An agent names it as the docker CLI does: by ID prefix or name too.
    const id = (yield* resolve(state, input.kind, input.id))?.id ?? input.id;
    const entry = state.view.entries.get(DockerInventory.dockerEntryKey(input.kind, id));
    const row = state.rows.get(DockerResources.dockerRowKey(input.kind, id));
    if (
      row === undefined ||
      entry === undefined ||
      (input.kind === "volume" && row.createdAtMs !== entry.createdAtMs)
    ) {
      return yield* new DockerActionRefused({
        reason: "Keep applies only to what a thread or project owns.",
      });
    }
    if (
      actor.kind === "agent" &&
      !(
        (row.owner.kind === "thread" && row.owner.threadId === actor.threadId) ||
        (row.owner.kind === "project" &&
          actor.projectScope &&
          row.owner.projectId === actor.projectId)
      )
    ) {
      if (isActiveAncestor(actor.lineage ?? NO_DELEGATION, row.owner)) {
        return yield* new DockerActionRefused({
          reason: ancestorWriteRefusal(
            `${input.kind} ${entry.name}`,
            input.keep ? "keep" : "unkeep",
          ),
        });
      }
      return yield* new DockerNotOwned({
        resource: `${input.kind} ${entry.name}`,
        owner: row.owner,
      });
    }
    if (!input.keep) {
      if (row.keep === null) return;
      if (actor.kind === "agent" && row.keep !== "agent") {
        return yield* new DockerActionRefused({
          reason: `Noli: ${input.kind} ${entry.name} was kept by the user; ask the user.`,
        });
      }
      yield* resources
        .update(state.engineId, input.kind, id, { keep: null })
        .pipe(Effect.catch(unrecorded));
      return;
    }
    const pin = actor.kind === "user" ? "user" : "agent";
    if ((row.keep === pin || row.keep === "user") && row.removeAfterMs === null) return;
    if (yield* removesItself(state, input.kind, id)) {
      return yield* new DockerActionRefused({
        reason: `${entry.name} removes itself when it stops, so it can't be kept.`,
      });
    }
    // Keep on a pending removal (its thread was deleted) moves it to the project instead.
    yield* resources
      .update(
        state.engineId,
        input.kind,
        id,
        row.removeAfterMs === null
          ? { keep: pin }
          : {
              keep: row.keep ?? pin,
              removeAfterMs: null,
              owner: { kind: "project", projectId: row.owner.projectId },
            },
      )
      .pipe(Effect.catch(unrecorded));
  }, Effect.scoped);

  const listAccess = Effect.fn("DockerProxy.listAccess")(function* (input: DockerListAccessInput) {
    const state = yield* engineState();
    const all: Array<DockerAccessList["entries"][number]> = [];
    for (const grants of state.access.values()) {
      for (const grant of grants.values()) {
        if (grant.threadId === null) continue;
        if (input.threadId !== undefined && grant.threadId !== input.threadId) continue;
        const entry = state.view.entries.get(
          DockerInventory.dockerEntryKey(grant.kind, grant.dockerId),
        );
        all.push({
          threadId: grant.threadId,
          kind: grant.kind,
          id: grant.dockerId,
          name: entry?.name ?? grant.dockerId,
          ...(entry?.state === undefined ? {} : { state: entry.state }),
          grantedAt: DateTime.makeUnsafe(grant.grantedAtMs),
          replacement: grant.replacementOf !== null,
        });
      }
    }
    all.sort(
      (left, right) =>
        DateTime.toEpochMillis(right.grantedAt) - DateTime.toEpochMillis(left.grantedAt) ||
        left.id.localeCompare(right.id),
    );
    return {
      entries: all.slice(0, DOCKER_ACCESS_LIST_MAX),
      more: Math.max(0, all.length - DOCKER_ACCESS_LIST_MAX),
    } satisfies DockerAccessList;
  }, Effect.scoped);

  /** Whether a Revoke names this resource: one of those given, or any. */
  const revokeNames = (input: DockerRevokeAccessInput) => {
    const named =
      input.resources === undefined
        ? null
        : new Set(input.resources.map((key) => `${key.kind}:${key.id}`));
    return (key: string) => named === null || named.has(key);
  };

  /** The thread's access rows a Revoke names: the resources given, or all of them. */
  const revokedRows = (state: EngineState, input: DockerRevokeAccessInput) => {
    const names = revokeNames(input);
    const found: Array<DockerResources.DockerAccessRow> = [];
    for (const [key, grants] of state.access) {
      const grant = grants.get(input.threadId);
      if (grant !== undefined && names(key)) found.push(grant);
    }
    return found;
  };

  /**
   * The thread's own live containers. A paused one keeps its mounts and gets them back on unpause,
   * so it counts too; restarting reads as running.
   */
  const liveContainers = (state: EngineState, threadId: ThreadId) =>
    [...state.view.entries.values()].filter(
      (entry) =>
        entry.kind === "container" &&
        (entry.state === "running" || entry.state === "paused") &&
        entry.owner.kind === "thread" &&
        entry.owner.threadId === threadId,
    );

  /**
   * Whether one container uses any of these resources of yours: null when it doesn't or is gone,
   * `checked: false` when Docker answers anything else. `stopSeconds` is its own stop timeout or
   * Docker's 10, capped so a stop answers within the engine's request timeout.
   */
  const accessUse = Effect.fnUntraced(function* (
    state: EngineState,
    keys: ReadonlySet<string>,
    entry: { readonly id: string; readonly name: string },
  ) {
    const inspect = yield* state.docker.send(
      "inspect container",
      "GET",
      INSPECT_PATHS.container(entry.id),
    );
    if (inspect.status === 404) return null;
    if (inspect.status !== 200) return { id: entry.id, name: entry.name, checked: false } as const;
    const json = record(inspect.body);
    const deps = yield* inspectContainerDependencies(state, json, {
      rootId: entry.id,
      strict: true,
      collectVolumes: false,
    }).pipe(
      Effect.catchTags({
        DockerLookupFailed: () => Effect.succeed(null),
      }),
    );
    if (deps === null) return { id: entry.id, name: entry.name, checked: false } as const;
    if (!deps.yours.some((target) => keys.has(`${target.kind}:${target.id}`))) return null;
    const own = record(json.Config).StopTimeout;
    const stopSeconds = Math.min(typeof own === "number" && own >= 0 ? own : 10, 20);
    return { id: entry.id, name: entry.name, checked: true, stopSeconds } as const;
  });

  const accessKeys = (revoked: ReadonlyArray<DockerResources.DockerAccessRow>) =>
    new Set(revoked.map((grant) => `${grant.kind}:${grant.dockerId}`));

  const previewRevoke = Effect.fn("DockerProxy.previewRevoke")(function* (
    input: DockerRevokeAccessInput,
  ) {
    const state = yield* engineState();
    const keys = accessKeys(revokedRows(state, input));
    // One container that can't be read (a hung kill holds its lock) mustn't block the dialog:
    // it is left off, and the revoke's own notice names it.
    const uses = yield* Effect.forEach(
      liveContainers(state, input.threadId),
      (entry) => accessUse(state, keys, entry).pipe(Effect.orElseSucceed(() => null)),
      { concurrency: 4 },
    );
    const stops = uses.flatMap((use) =>
      use?.checked === true ? [{ id: use.id, name: use.name }] : [],
    );
    return { stops };
  }, Effect.scoped);

  const revokeAccess = Effect.fn("DockerProxy.revokeAccess")(function* (
    input: DockerRevokeAccessInput,
  ) {
    const state = yield* engineState();
    const thread = bound.get(input.threadId);
    // Read from the live mirror and ended there in one step, under the thread's lock: a grant
    // recorded before it is revoked with it, and a request after it finds no access and no slot.
    const end = Effect.gen(function* () {
      // An earlier Revoke of these that the database missed counts again, so a retry records it.
      const names = revokeNames(input);
      const unsaved = (yield* resources.unsavedAccessEnds(input.threadId)).filter(
        (row) =>
          row.engineId === state.engineId &&
          names(DockerResources.dockerRowKey(row.kind, row.dockerId)),
      );
      const live = revokedRows(state, input);
      const revoked = [...live, ...unsaved];
      if (revoked.length === 0) return null;
      if (thread !== undefined) {
        const ended = accessKeys(revoked);
        thread.revoked.count += 1;
        for (const use of ended)
          thread.revoked.at.set(slotKey(state.engineId, use), thread.revoked.count);
        // Only the rebuilds this revoke reaches: of a revoked container, or one using what it revoked.
        for (const [key, slot] of thread.slots) {
          if (
            slot.engineId === state.engineId &&
            (ended.has(`container:${slot.originalId}`) ||
              [...slot.uses].some((use) => ended.has(use)))
          ) {
            thread.slots.delete(key);
          }
        }
      }
      return { revoked, persist: yield* resources.endAccessNow(input.threadId, live) };
    });
    const ended = yield* thread === undefined ? end : thread.bookkeeping.withPermit(end);
    if (ended === null) return { stops: [] } satisfies DockerRevokePreview;
    const { revoked } = ended;
    // Ended in memory already, so what used it stops either way; a missed write answers an error
    // once that is done, and stays pending for a retry.
    const persisted = yield* Effect.result(ended.persist);
    // Nothing new starts through the proxy with the access ended, so one read finds every user.
    // A container Docker can't answer for doesn't hold up the others; the thread hears about it.
    const keys = accessKeys(revoked);
    const uses = yield* Effect.forEach(
      liveContainers(state, input.threadId),
      (entry) =>
        accessUse(state, keys, entry).pipe(
          Effect.orElseSucceed(() => ({ id: entry.id, name: entry.name, checked: false }) as const),
        ),
      { concurrency: 4 },
    );
    const stops = uses.filter((use) => use !== null && use.checked);
    const unchecked = uses.filter((use) => use !== null && !use.checked);
    const closing = new Set([
      ...revoked.filter((grant) => grant.kind === "container").map((grant) => grant.dockerId),
      ...stops.map((stop) => stop.id),
    ]);
    if (thread !== undefined) {
      for (const [conn, stream] of thread.streams) {
        if (closing.has(stream.containerId)) conn.destroy();
      }
    }
    // The answer doesn't wait for the stops; the access already ended above.
    runFork(
      Effect.all(
        [
          Effect.forEach(
            unchecked,
            (use) =>
              approvals.notice(
                input.threadId,
                `Couldn't check container ${use.name}; it may still use what you revoked.`,
              ),
            { discard: true },
          ),
          Effect.forEach(
            stops,
            (stop) =>
              state.docker
                .send("stop container", "POST", `/containers/${stop.id}/stop?t=${stop.stopSeconds}`)
                .pipe(
                  Effect.map(
                    (answer) =>
                      answer.status === 304 ||
                      answer.status === 404 ||
                      (answer.status >= 200 && answer.status < 300),
                  ),
                  Effect.orElseSucceed(() => false),
                  Effect.flatMap((stopped) =>
                    stopped
                      ? Effect.void
                      : Effect.logWarning(
                          "Could not stop a container after revoking Docker access.",
                          { containerId: stop.id },
                        ).pipe(
                          Effect.andThen(
                            approvals.notice(
                              input.threadId,
                              `Couldn't stop container ${stop.name}; it still uses what you revoked.`,
                            ),
                          ),
                        ),
                  ),
                ),
            { concurrency: 4, discard: true },
          ),
        ],
        { discard: true },
      ),
    );
    if (persisted._tag === "Failure") return yield* unrecorded(persisted.failure);
    return {
      stops: stops.map((stop) => ({ id: stop.id, name: stop.name })),
    } satisfies DockerRevokePreview;
  }, Effect.scoped);

  /** The thread an MCP session was issued for, as a Docker actor; refused while agents' Docker is off. */
  const agentActor = Effect.fn("DockerProxy.agentActor")(function* (threadId: ThreadId) {
    const thread = yield* threadRoots(threadId);
    if (thread === null) {
      return yield* new DockerActionRefused({ reason: "Noli: this thread isn't on this machine." });
    }
    const { policy, agentProjectScope } = yield* policyFor(thread.projectId);
    if (!policy.agentSockets) {
      return yield* new DockerActionRefused({
        reason:
          "Noli: Docker is off for agents on this machine. The user can turn on Give agents a Docker socket in Settings › Agents › Docker.",
      });
    }
    const lineage = yield* lineageFor(threadId, thread.isSubagent);
    return {
      kind: "agent",
      threadId,
      projectId: thread.projectId,
      projectScope: agentProjectScope,
      isSubagent: thread.isSubagent,
      lineage,
    } satisfies AgentActor;
  });

  const standpointOf = (state: EngineState, actor: AgentActor): Standpoint => ({
    docker: state.docker,
    engineId: state.engineId,
    engineSocket: state.engineSocket,
    rows: state.rows,
    access: state.access,
    helpers: state.helpers,
    view: state.view,
    projectScope: actor.projectScope,
    bound: { threadId: actor.threadId, projectId: actor.projectId },
    isSubagent: actor.isSubagent ?? false,
    lineage: actor.lineage ?? NO_DELEGATION,
  });

  const isRuntimeTarget = (
    engineId: string,
    kind: DockerResourceKind,
    found: Resolved,
  ): boolean => {
    if (kind === "network") return false;
    if (isRuntimeResource(engineId, kind, found.id, found.name)) return true;
    if (kind === "image") {
      const tags = Array.isArray(found.json.RepoTags) ? found.json.RepoTags.map(text) : [];
      return tags.some(
        (tag) =>
          tag !== "" &&
          tag !== "<none>:<none>" &&
          isRuntimeResource(engineId, "image", found.id, tag),
      );
    }
    return false;
  };

  const resolveTarget = Effect.fnUntraced(function* (
    state: EngineState,
    kind: DockerResourceKind,
    ref: string,
  ) {
    const found = yield* resolve(state, kind, ref);
    if (found === null || isRuntimeTarget(state.engineId, kind, found)) {
      return yield* new DockerActionRefused({ reason: `Noli: there is no ${kind} ${ref}.` });
    }
    return found;
  });

  const dockerRefusal = (
    operation: string,
    answer: { readonly status: number; readonly body: unknown },
  ) =>
    new DockerActionRefused({
      reason: `Docker: ${text(record(answer.body).message) || `${operation} failed (HTTP ${answer.status}).`}`,
    });

  /** Asks in the thread for an MCP call; a Decline refuses as not the thread's, naming you. */
  const askAgent = Effect.fnUntraced(function* (
    who: Standpoint,
    question: Omit<DockerApprovals.DockerAskInput, "threadId" | "projectId">,
    resource: string,
  ) {
    const held = yield* holdFor(who, question, undefined);
    if (!("refusal" in held)) return;
    if (held.refusal === question.declined) {
      return yield* new DockerNotOwned({ resource, owner: { kind: "user" } });
    }
    return yield* new DockerActionRefused({ reason: held.refusal });
  });

  /**
   * What an agent may do with a container, volume or network: its own (the project's when
   * granted) or yours it has access to, asking for access to another of yours. Another thread's
   * or project's is refused, naming the owner.
   */
  const agentReach = Effect.fnUntraced(function* (
    who: Standpoint,
    kind: DockerResources.DockerAccessKind,
    found: Resolved,
    operation: string,
    tool: string,
  ) {
    const standing = standingOf(who, kind, found);
    switch (standing.kind) {
      case "other":
        return yield* new DockerNotOwned({
          resource: `${kind} ${found.name}`,
          owner: describeOwner(standing.owner),
        });
      case "ancestor":
        return yield* new DockerActionRefused({
          reason: ancestorWriteRefusal(`${kind} ${found.name}`, operation, true),
        });
      case "own":
      case "access":
        return { standing, waited: false } as const;
      case "yours": {
        const target = targetOf(kind, found);
        let waited = false;
        if (yield* threadAsks(who.bound.threadId)) {
          yield* askAgent(
            who,
            yield* accessQuestion(
              who,
              [target],
              `${operation} your ${kind} ${found.name}`,
              `${who.bound.threadId}\u0000mcp ${tool} ${kind}:${found.id}`,
            ),
            `${kind} ${found.name}`,
          );
          waited = true;
        } else {
          yield* grantUnasked(who, [target]);
        }
        const grant = accessOf(who, kind, found);
        if (grant === undefined) {
          return yield* new DockerActionRefused({ reason: accessChanged([target]) });
        }
        return { standing: { kind: "access", grant } satisfies Standing, waited } as const;
      }
    }
  });

  /** Reading one of yours or an active ancestor's needs no access; another's is refused. */
  const agentRead = (who: Standpoint, kind: DockerResources.DockerAccessKind, found: Resolved) => {
    const standing = standingOf(who, kind, found);
    switch (standing.kind) {
      case "other":
        return Effect.fail(
          new DockerNotOwned({
            resource: `${kind} ${found.name}`,
            owner: describeOwner(standing.owner),
          }),
        );
      case "own":
      case "ancestor":
      case "access":
      case "yours":
        return Effect.void;
    }
  };

  /** The thread's own container uses resources of ancestors or yours: starting it checks both. */
  const agentTouches = Effect.fnUntraced(function* (
    who: Standpoint,
    container: Resolved,
    subjectAdopted: boolean,
    operation: string,
    tool: string,
  ) {
    const deps = yield* inspectContainerDependencies(who, container.json, {
      rootId: container.id,
      strict: true,
      collectVolumes: false,
    }).pipe(
      Effect.catchTags({
        DockerLookupFailed: (error) =>
          Effect.fail(new DockerActionRefused({ reason: error.message })),
      }),
    );
    if (!subjectAdopted) {
      const expired = expiredAncestorOwnedUsed(who.lineage, who.bound.threadId, deps);
      if (expired.kind === "unavailable") {
        return yield* new DockerActionRefused({ reason: LINEAGE_UNAVAILABLE });
      }
      if (expired.kind === "expired") {
        return yield* new DockerActionRefused({
          reason: expiredAncestorRefusal(container.name, expired.resources),
        });
      }
    }
    const missing = deps.yours.filter((target) => accessOf(who, target.kind, target) === undefined);
    if (missing.length === 0) return { waited: false } as const;
    if (!(yield* threadAsks(who.bound.threadId))) {
      yield* grantUnasked(who, missing);
      return { waited: false } as const;
    }
    yield* askAgent(
      who,
      yield* accessQuestion(
        who,
        missing,
        `${operation} ${container.name}, which uses ${listText(missing.map((target) => `your ${target.kind} ${target.name}`))}`,
        `${who.bound.threadId}\u0000mcp ${tool} container:${container.id}`,
      ),
      `${missing[0]!.kind} ${missing[0]!.name}`,
    );
    return { waited: true } as const;
  });

  const emptyKindCounts = (): Record<DockerResourceKind, number> => ({
    container: 0,
    image: 0,
    volume: 0,
    network: 0,
  });

  const shortId = (entry: DockerInventory.DockerEntry) =>
    entry.kind === "volume" ? entry.id : entry.id.replace(/^sha256:/, "").slice(0, 12);

  /** The thread's resources (the project's too with `project`), and yours it has access to. */
  const agentList = Effect.fn("DockerProxy.agentList")(function* (
    actor: AgentActor,
    scope: "thread" | "project",
  ) {
    if (scope === "project" && !actor.projectScope) {
      return yield* new DockerActionRefused({
        reason:
          "Noli: agents may act on this project's Docker resources only when the user allows it in Settings › Agents › Docker. Scope thread lists this thread's.",
      });
    }
    const state = yield* engineState();
    const listed: Array<DockerInventory.DockerEntry> = [];
    const hidden = { user: emptyKindCounts(), other: emptyKindCounts() };
    for (const entry of state.view.entries.values()) {
      const { owner } = entry;
      const shown =
        canAgentReadOwner(actor, owner, scope) ||
        (owner.kind === "user" && entry.access?.includes(actor.threadId) === true);
      if (shown) listed.push(entry);
      else hidden[owner.kind === "user" ? "user" : "other"][entry.kind] += 1;
    }
    listed.sort(compareDockerEntries);
    const counted = (counts: Record<DockerResourceKind, number>) =>
      listText(
        (["container", "image", "volume", "network"] as const).flatMap((kind) =>
          counts[kind] === 0 ? [] : [`${counts[kind]} ${kind}${counts[kind] === 1 ? "" : "s"}`],
        ),
      );
    const notShown = [
      counted(hidden.user) === "" ? "" : `the user's ${counted(hidden.user)}`,
      counted(hidden.other) === "" ? "" : `other threads' and projects' ${counted(hidden.other)}`,
    ].filter((part) => part !== "");
    return {
      resources: listed.slice(0, DOCKER_TOOL_LIST_MAX).map((entry) => ({
        kind: entry.kind,
        id: shortId(entry),
        name: entry.name,
        owner:
          entry.owner.kind === "user"
            ? ("access" as const)
            : entry.owner.kind === "thread" && entry.owner.threadId !== actor.threadId
              ? ("ancestor" as const)
              : entry.owner.kind,
        ...(entry.state === undefined ? {} : { state: entry.state }),
        ...(entry.image === undefined ? {} : { image: entry.image }),
        ...(entry.ports === undefined || entry.ports.length === 0 ? {} : { ports: entry.ports }),
        ...(entry.compose === undefined
          ? {}
          : { compose: `${entry.compose.project}/${entry.compose.service}` }),
        keep: entry.keep,
      })),
      more: Math.max(0, listed.length - DOCKER_TOOL_LIST_MAX),
      notShown:
        notShown.length === 0
          ? ""
          : `Not shown: ${notShown.join("; ")}. docker ps -a shows their names, images, state and ports.`,
    } satisfies DockerToolListResult;
  }, Effect.scoped);

  const inspect = Effect.fn("DockerProxy.inspect")(function* (
    target: DockerToolTarget,
    actor: DockerActor,
  ) {
    const state = yield* engineState();
    const found = yield* resolveTarget(state, target.kind, target.id);
    // Images are readable by anyone, as are the built-in networks.
    if (
      actor.kind === "agent" &&
      target.kind !== "image" &&
      !(target.kind === "network" && isBuiltIn(found))
    ) {
      yield* agentRead(standpointOf(state, actor), target.kind, found);
    }
    const json = toJsonText(found.json);
    return json.length <= DOCKER_TOOL_OUTPUT_MAX_BYTES
      ? { inspect: found.json, truncated: false }
      : { inspect: json.slice(0, DOCKER_TOOL_OUTPUT_MAX_BYTES), truncated: true };
  }, Effect.scoped);

  const logs = Effect.fn("DockerProxy.logs")(function* (
    input: DockerToolLogsInput,
    actor: DockerActor,
  ) {
    const state = yield* engineState();
    const found = yield* resolveTarget(state, "container", input.container);
    if (actor.kind === "agent") yield* agentRead(standpointOf(state, actor), "container", found);
    const tail = Math.min(input.tail ?? 100, DOCKER_TOOL_LOG_LINES_MAX);
    const answer = yield* state.docker.read(
      "container logs",
      `/containers/${found.id}/logs?stdout=1&stderr=1&tail=${tail}`,
    );
    if (answer.status !== 200) {
      return yield* dockerRefusal("reading the logs", {
        status: answer.status,
        body: parseJson(answer.bytes),
      });
    }
    return dockerLogText(answer.bytes, record(found.json.Config).Tty === true, {
      lines: tail,
      bytes: DOCKER_TOOL_OUTPUT_MAX_BYTES,
    });
  }, Effect.scoped);

  const logStream = (input: DockerLogsInput) =>
    Stream.unwrap(
      Effect.gen(function* () {
        const state = yield* engineState();
        const found = yield* resolveTarget(state, "container", input.container);
        const body = yield* state.docker.openStream(
          "container logs",
          `/containers/${found.id}/logs?stdout=1&stderr=1&tail=${input.tail}&follow=${input.follow ? 1 : 0}`,
        );
        return dockerLogChunks(body, record(found.json.Config).Tty === true);
      }),
    ).pipe(
      Stream.catchTag("DockerRequestError", (error) =>
        Stream.fail(
          new DockerActionRefused({
            reason: `Docker: reading the logs failed (HTTP ${error.status}).`,
          }),
        ),
      ),
      Stream.withSpan("DockerProxy.logStream"),
    );

  const CONTAINER_ACTIONS = {
    stop: { verb: "stopping", done: "Stopped", unchanged: "was already stopped" },
    start: { verb: "starting", done: "Started", unchanged: "was already running" },
    restart: { verb: "restarting", done: "Restarted", unchanged: "was already running" },
  } as const;

  /**
   * Stop, start or restart a container. A start or restart checks its bind sources again, as
   * Docker resolves them again, and the thread's own container that uses yours needs that access.
   */
  const containerAction = Effect.fn("DockerProxy.containerAction")(function* (
    action: keyof typeof CONTAINER_ACTIONS,
    ref: string,
    actor: DockerActor,
  ) {
    const { verb, done, unchanged } = CONTAINER_ACTIONS[action];
    const state = yield* engineState();
    let currentFound = yield* resolveTarget(state, "container", ref);
    let check: ReturnType<typeof startCheckOf> = null;
    if (actor.kind === "agent") {
      let who = standpointOf(state, actor);
      const reached = yield* agentReach(who, "container", currentFound, verb, action);
      let standing: Standing = reached.standing;
      let waited = reached.waited;
      if (action !== "stop" && standing.kind === "own") {
        const touched = yield* agentTouches(who, currentFound, standing.row.adopted, verb, action);
        if (touched.waited) waited = true;
      }
      if (waited) {
        who = yield* refreshStandpoint(who);
        currentFound = yield* resolveTarget(state, "container", currentFound.id);
        standing = standingOf(who, "container", currentFound);
        switch (standing.kind) {
          case "other":
            return yield* new DockerNotOwned({
              resource: `container ${currentFound.name}`,
              owner: describeOwner(standing.owner),
            });
          case "ancestor":
            return yield* new DockerActionRefused({
              reason: ancestorWriteRefusal(`container ${currentFound.name}`, verb, true),
            });
          case "yours":
            return yield* new DockerActionRefused({
              reason: accessChanged([targetOf("container", currentFound)]),
            });
          case "own":
            if (action !== "stop") {
              const deps = yield* inspectContainerDependencies(who, currentFound.json, {
                rootId: currentFound.id,
                strict: true,
                collectVolumes: false,
              }).pipe(
                Effect.catchTags({
                  DockerLookupFailed: (error) =>
                    Effect.fail(new DockerActionRefused({ reason: error.message })),
                }),
              );
              if (!standing.row.adopted) {
                const expired = expiredAncestorOwnedUsed(who.lineage, who.bound.threadId, deps);
                if (expired.kind === "unavailable") {
                  return yield* new DockerActionRefused({ reason: LINEAGE_UNAVAILABLE });
                }
                if (expired.kind === "expired") {
                  return yield* new DockerActionRefused({
                    reason: expiredAncestorRefusal(currentFound.name, expired.resources),
                  });
                }
              }
              const lost = deps.yours.filter(
                (target) => accessOf(who, target.kind, target) === undefined,
              );
              if (lost.length > 0) {
                return yield* new DockerActionRefused({ reason: accessChanged(lost) });
              }
            }
            break;
          case "access":
            break;
        }
      }
      check = startCheckOf(who, standing);
    } else {
      const row = state.rows.get(DockerResources.dockerRowKey("container", currentFound.id));
      check = row !== undefined && !row.adopted ? rowCheck(row) : null;
    }
    if (action !== "stop" && check !== null) {
      const outside = yield* bindViolations(currentFound.json, check, state.engineSocket);
      if (outside.length > 0) {
        return yield* new DockerActionRefused({
          reason: `Noli: ${currentFound.name} mounts ${outside.join(", ")}, which now leads outside what it may mount, so it wasn't started.`,
        });
      }
    }
    const answer = yield* state.docker.send(
      `${action} container`,
      "POST",
      `/containers/${currentFound.id}/${action}`,
    );
    if (answer.status === 304) return `${currentFound.name} ${unchanged}.`;
    if (answer.status !== 204) return yield* dockerRefusal(`${verb} ${currentFound.name}`, answer);
    return `${done} ${currentFound.name}.`;
  }, Effect.scoped);

  /**
   * Removes a resource. An agent's must be its own (the project's when granted) and not kept, or
   * yours it has access to, asking for access first; a volume of yours asks every time, since its
   * data goes with it. A container's anonymous volumes stay, as with `docker rm` without `-v`.
   */
  const removeResource = Effect.fn("DockerProxy.remove")(function* (
    target: DockerToolTarget,
    actor: DockerActor,
  ) {
    const state = yield* engineState();
    const found = yield* resolveTarget(state, target.kind, target.id);
    const who = actor.kind === "agent" ? standpointOf(state, actor) : null;
    const label = `${target.kind} ${found.name || target.id}`;
    if (target.kind === "image") {
      if (who !== null && ownTagOnly(who, found, target.id) === null) {
        const row = ownerOf(who, "image", found);
        if (row === null || !inScope(who, row.owner)) {
          if (row !== null && isActiveAncestor(who.lineage, row.owner)) {
            return yield* new DockerActionRefused({
              reason: ancestorWriteRefusal(label, "remove"),
            });
          }
          return yield* new DockerNotOwned({
            resource: label,
            owner: describeOwner(row?.owner ?? null),
          });
        }
      }
      const removed = yield* removeImage(state, who, found, target.id, (id, query) =>
        state.docker
          .send("remove image", "DELETE", `/images/${id ?? encodeURI(target.id)}?${query}`)
          .pipe(Effect.orElseSucceed(() => ({ status: 0, body: null }))),
      );
      if ("refusal" in removed) return yield* new DockerActionRefused({ reason: removed.refusal });
      if (removed.done.status !== 200)
        return yield* dockerRefusal(`removing ${label}`, removed.done);
      return `Removed ${label}.`;
    }
    if (who !== null) {
      if (target.kind === "network" && isBuiltIn(found)) {
        return yield* new DockerNotOwned({ resource: label, owner: { kind: "user" } });
      }
      const standing = standingOf(who, target.kind, found);
      switch (standing.kind) {
        case "other":
          return yield* new DockerNotOwned({
            resource: label,
            owner: describeOwner(standing.owner),
          });
        case "ancestor":
          return yield* new DockerActionRefused({
            reason: ancestorWriteRefusal(label, "remove", true),
          });
        case "own":
          if (standing.row.keep !== null) {
            return yield* new DockerActionRefused({
              reason: `Noli: ${label} is kept; ask the user.`,
            });
          }
          break;
        case "yours":
        case "access":
          if (target.kind === "volume") {
            if (yield* threadAsks(who.bound.threadId)) {
              yield* askAgent(
                who,
                removeVolumeQuestion(
                  found,
                  `${who.bound.threadId}\u0000mcp remove volume:${found.id}:${found.createdAtMs}`,
                ),
                label,
              );
              const now = yield* resolve(state, "volume", found.name);
              if (now === null || now.createdAtMs !== found.createdAtMs) {
                return yield* new DockerActionRefused({ reason: volumeChanged(found) });
              }
            }
          } else {
            yield* agentReach(who, target.kind, found, "removing", "remove");
          }
          break;
      }
    }
    if (target.kind === "volume") yield* volumeFiles.removeHelpers(state.docker, found.name);
    const answer = yield* state.docker.send(
      `remove ${target.kind}`,
      "DELETE",
      target.kind === "container"
        ? `/containers/${found.id}?v=false`
        : INSPECT_PATHS[target.kind](found.id),
    );
    if (answer.status !== 204 && answer.status !== 200) {
      return yield* dockerRefusal(`removing ${label}`, answer);
    }
    return `Removed ${label}.`;
  }, Effect.scoped);

  const ancestorFilter = (imageId: string) =>
    encodeURIComponent(JSON.stringify({ ancestor: [imageId] }));

  /**
   * Removes a recorded resource if still recorded as `still` expects, not kept, and the same one.
   * Containers go with `v=false`, stopped first when `stop`, else left while running (a cleanup
   * plan lists only stopped ones); an image only with all its tags recorded, no container using
   * it, and shared only when `shared` allows.
   */
  const removeChecked = Effect.fnUntraced(function* (
    planned: DockerResources.DockerResourceRow,
    still: (row: DockerResources.DockerResourceRow) => boolean,
    shared: boolean,
    stop: boolean,
  ) {
    const state = yield* engineState().pipe(
      Effect.catchTags({ DockerActionRefused: () => Effect.succeed(null) }),
    );
    if (state === null || state.engineId !== planned.engineId) {
      return { kind: "unavailable" } as const;
    }
    const row = state.rows.get(DockerResources.dockerRowKey(planned.kind, planned.dockerId));
    if (row === undefined) return { kind: "gone" } as const;
    if (!still(row)) return { kind: "skipped" } as const;
    if (row.kind === "tag") return { kind: "gone" } as const;
    if (row.keep !== null) return { kind: "kept", reason: "kept" } as const;
    const answer = yield* state.docker.send(
      `inspect ${row.kind}`,
      "GET",
      INSPECT_PATHS[row.kind](row.dockerId),
    );
    // Only a 404 is absence: on any other failure the row stays and is tried again later.
    if (answer.status !== 200 && answer.status !== 404) return { kind: "unavailable" } as const;
    if (answer.status === 404) return { kind: "gone" } as const;
    const found = inspected(row.kind, answer);
    if (found === null) return { kind: "unavailable" } as const;
    if (found.id !== row.dockerId) return { kind: "gone" } as const;
    if (row.kind === "volume" && found.createdAtMs !== row.createdAtMs) {
      return { kind: "gone" } as const;
    }
    const outcome = (answer: { readonly status: number; readonly body: unknown }) =>
      answer.status === 200 || answer.status === 204
        ? ({ kind: "removed" } as const)
        : answer.status === 404
          ? ({ kind: "gone" } as const)
          : ({
              kind: "kept",
              reason: text(record(answer.body).message) || `HTTP ${answer.status}`,
            } as const);
    switch (row.kind) {
      case "container": {
        if (!stop) {
          const current = record(found.json.State);
          if (current.Running === true || current.Paused === true || current.Restarting === true) {
            return { kind: "kept", reason: "in use" } as const;
          }
        } else {
          const stopped = yield* state.docker.send(
            "stop container",
            "POST",
            `/containers/${found.id}/stop`,
          );
          if (stopped.status === 404) return { kind: "gone" } as const;
        }
        const removed = yield* state.docker.send(
          "remove container",
          "DELETE",
          `/containers/${found.id}?v=false&force=false`,
        );
        // A `--rm` container is already being removed by Docker once it stopped.
        if (removed.status === 409 && record(record(found.json).HostConfig).AutoRemove === true) {
          return { kind: "gone" } as const;
        }
        return outcome(removed);
      }
      case "network":
      case "volume":
        if (row.kind === "volume") yield* volumeFiles.removeHelpers(state.docker, found.name);
        return outcome(
          yield* state.docker.send(
            `remove ${row.kind}`,
            "DELETE",
            INSPECT_PATHS[row.kind](found.id),
          ),
        );
      case "image": {
        if (row.shared && !shared) {
          return { kind: "kept", reason: "shared with another thread" } as const;
        }
        const repoTags = (Array.isArray(found.json.RepoTags) ? found.json.RepoTags : [])
          .map(text)
          .filter((tag) => tag !== "" && tag !== "<none>:<none>");
        const foreign = repoTags.filter((tag) => !row.tags.includes(tag));
        if (foreign.length > 0) {
          return { kind: "kept", reason: `has other tags (${foreign.join(", ")})` } as const;
        }
        // Checked first: removing by ID untags its other names before Docker could refuse.
        const users = yield* state.docker.send(
          "list containers",
          "GET",
          `/containers/json?all=1&filters=${ancestorFilter(found.id)}`,
        );
        if (users.status !== 200 || !Array.isArray(users.body) || users.body.length > 0) {
          return { kind: "kept", reason: "in use" } as const;
        }
        const removed = yield* removeImage(state, null, found, found.id, (id, query) =>
          state.docker
            .send("remove image", "DELETE", `/images/${id ?? found.id}?${query}`)
            .pipe(Effect.orElseSucceed(() => ({ status: 0, body: null }))),
        );
        return "refusal" in removed
          ? ({ kind: "kept", reason: removed.refusal } as const)
          : outcome(removed.done);
      }
    }
  }, Effect.scoped);

  /** A due removal (deletion rules, maintenance): skipped unless it is still due. */
  const removeRecorded = Effect.fn("DockerProxy.removeRecorded")(function* (
    due: DockerResources.DockerResourceRow,
    nowMs: number,
  ) {
    return yield* removeChecked(
      due,
      (row) => row.removeAfterMs !== null && row.removeAfterMs <= nowMs,
      false,
      true,
    );
  });

  /**
   * A cleanup plan's item: skipped when its row changed since the plan (owner, Keep, shared,
   * tags, a removal scheduled or cancelled). Clean up may remove a shared image; Prune never
   * plans one.
   */
  const removePlanned = Effect.fn("DockerProxy.removePlanned")(function* (
    planned: DockerResources.DockerResourceRow,
  ) {
    return yield* removeChecked(
      planned,
      (row) => DockerResources.sameRecord(row, planned),
      planned.shared,
      false,
    );
  });

  /** Stops the thread's running containers for an archive; unarchive starts the same ones. */
  const suspendThread = Effect.fn("DockerProxy.suspendThread")(function* (
    rows: ReadonlyArray<DockerResources.DockerResourceRow>,
  ) {
    const state = yield* engineState();
    const running = rows.filter(
      (row) =>
        row.kind === "container" &&
        row.engineId === state.engineId &&
        state.view.entries.get(DockerInventory.dockerEntryKey("container", row.dockerId))?.state ===
          "running",
    );
    const stopped: Array<string> = [];
    const removedByDocker: Array<string> = [];
    yield* Effect.forEach(
      running,
      Effect.fnUntraced(function* (row) {
        const found = yield* resolve(state, "container", row.dockerId);
        if (found === null) return;
        const answer = yield* state.docker.send(
          "stop container",
          "POST",
          `/containers/${found.id}/stop`,
        );
        if (answer.status !== 204) return;
        if (record(found.json.HostConfig).AutoRemove === true) {
          removedByDocker.push(found.name);
          return;
        }
        stopped.push(found.name);
        yield* resources
          .update(row.engineId, "container", row.dockerId, { stoppedBy: "archive" })
          .pipe(Effect.ignore);
      }),
      { concurrency: SUSPEND_CONCURRENCY, discard: true },
    );
    return { stopped, removedByDocker };
  }, Effect.scoped);

  /** Starts what archive stopped, each start rechecking its bind sources; answers what failed. */
  const resumeThread = Effect.fn("DockerProxy.resumeThread")(function* (
    rows: ReadonlyArray<DockerResources.DockerResourceRow>,
  ) {
    const state = yield* engineState();
    const failed: Array<string> = [];
    yield* Effect.forEach(
      rows.filter((row) => row.stoppedBy === "archive" && row.engineId === state.engineId),
      (row) =>
        containerAction("start", row.dockerId, { kind: "user" }).pipe(
          Effect.catch((error) =>
            Effect.sync(() => {
              // A container that is gone has nothing to start.
              if (!error.message.startsWith("Noli: there is no ")) failed.push(error.message);
            }),
          ),
          Effect.andThen(
            resources
              .update(row.engineId, "container", row.dockerId, { stoppedBy: null })
              .pipe(Effect.ignore),
          ),
        ),
      { concurrency: SUSPEND_CONCURRENCY, discard: true },
    );
    return failed;
  }, Effect.scoped);

  const entryOf = (state: EngineState, row: DockerResources.DockerResourceRow) =>
    row.kind === "tag"
      ? undefined
      : state.view.entries.get(DockerInventory.dockerEntryKey(row.kind, row.dockerId));
  const sizeOf = (state: EngineState, row: DockerResources.DockerResourceRow) =>
    row.kind === "tag"
      ? undefined
      : state.view.sizes.get(DockerInventory.dockerEntryKey(row.kind, row.dockerId));

  /**
   * What deleting the thread leaves to its project because a rule is off. A `--rm` container's
   * anonymous volumes go with it, so they are listed under it, or not at all when it is removed.
   */
  const previewThreadDeletion = Effect.fn("DockerProxy.previewThreadDeletion")(function* (
    threadId: ThreadId,
    rules: DockerCleanupRules,
  ) {
    const state = yield* engineState();
    const rows = (yield* resources.threadRows(threadId).pipe(Effect.catch(unrecorded))).filter(
      (row) => row.engineId === state.engineId && row.owner.kind === "thread",
    );
    const left = rows.filter(
      (row) => dockerCleanupLeaves(row, rules) && entryOf(state, row) !== undefined,
    );
    if (left.length === 0) {
      return { engineId: null, items: [], more: 0 } satisfies DockerThreadDeletionPreview;
    }
    const volumes = new Set(rows.filter((row) => row.kind === "volume").map((row) => row.dockerId));
    const containers = rows.filter(
      (row) =>
        row.kind === "container" &&
        (left.includes(row) ||
          entryOf(state, row)?.mounts?.some((name) => volumes.has(name)) === true),
    );
    // A `--rm` container's anonymous volumes, by container; Docker keeps its named ones.
    const removedWith = new Map<string, ReadonlyArray<string>>();
    yield* Effect.forEach(
      containers,
      Effect.fnUntraced(function* (row) {
        const found = yield* resolve(state, "container", row.dockerId);
        if (found === null || record(found.json.HostConfig).AutoRemove !== true) return;
        const mounted = (Array.isArray(found.json.Mounts) ? found.json.Mounts : [])
          .map(record)
          .filter((mount) => mount.Type === "volume" && volumes.has(text(mount.Name)))
          .map((mount) => text(mount.Name));
        const anonymous: Array<string> = [];
        for (const name of mounted) {
          const volume = yield* resolve(state, "volume", name);
          if (
            volume !== null &&
            record(volume.json.Labels)["com.docker.volume.anonymous"] !== undefined
          ) {
            anonymous.push(name);
          }
        }
        removedWith.set(row.dockerId, anonymous);
      }),
      { concurrency: SUSPEND_CONCURRENCY, discard: true },
    );
    const goesWithContainer = new Set([...removedWith.values()].flat());
    const items = left
      .filter((row) => !(row.kind === "volume" && goesWithContainer.has(row.dockerId)))
      .map((row) => {
        const entry = entryOf(state, row)!;
        const size = sizeOf(state, row);
        const withIt = removedWith.get(row.dockerId);
        return {
          kind: entry.kind,
          id: entry.id,
          createdAtMs: row.createdAtMs,
          name: entry.name,
          ...(size === undefined ? {} : { sizeBytes: size }),
          ...(withIt === undefined || withIt.length === 0 ? {} : { removedWith: withIt }),
        };
      });
    return {
      engineId: state.engineId,
      items: items.slice(0, DOCKER_DELETION_PREVIEW_MAX),
      more: Math.max(0, items.length - DOCKER_DELETION_PREVIEW_MAX),
    } satisfies DockerThreadDeletionPreview;
  }, Effect.scoped);

  /** What removing a project removes: its threads' and its own resources, volumes when asked. */
  const previewProjectRemoval = Effect.fn("DockerProxy.previewProjectRemoval")(function* (
    projectId: ProjectId,
  ) {
    const state = yield* engineState();
    const rows = (yield* resources.projectRows(projectId).pipe(Effect.catch(unrecorded))).filter(
      (row) => row.engineId === state.engineId && entryOf(state, row) !== undefined,
    );
    const counts = { containers: 0, networks: 0, images: 0, kept: 0 };
    const volumes: Array<DockerProjectRemovalPreview["volumes"][number]> = [];
    for (const row of rows) {
      if (row.kind === "tag") continue;
      if (row.keep !== null || (row.kind === "image" && row.shared)) counts.kept += 1;
      else if (row.kind === "volume") {
        const size = sizeOf(state, row);
        volumes.push({
          name: row.dockerId,
          createdAtMs: row.createdAtMs,
          ...(size === undefined ? {} : { sizeBytes: size }),
        });
      } else counts[`${row.kind}s`] += 1;
    }
    return {
      engineId: state.engineId,
      ...counts,
      volumes: volumes.slice(0, DOCKER_PROJECT_REMOVAL_VOLUMES_MAX),
      moreVolumes: Math.max(0, volumes.length - DOCKER_PROJECT_REMOVAL_VOLUMES_MAX),
    } satisfies DockerProjectRemovalPreview;
  }, Effect.scoped);

  const boundSubagentsWithStreams = () =>
    [...bound.values()].filter(
      (thread) => thread.isSubagent && (thread.streams.size > 0 || thread.eventsStreams.size > 0),
    );

  /** Closes open proxy streams on containers or events this subagent can no longer reach. */
  const teardownExpiredStreamsForThread = Effect.fnUntraced(function* (thread: BoundThread) {
    if (thread.streams.size === 0 && thread.eventsStreams.size === 0) return;
    const lineage = yield* lineageFor(thread.threadId, thread.isSubagent);
    for (const [conn, activeAncestors] of Array.from(thread.eventsStreams.entries())) {
      if (
        activeAncestors === null ||
        (activeAncestors.size > 0 &&
          (lineage.kind !== "known" || [...activeAncestors].some((id) => !lineage.active.has(id))))
      ) {
        conn.destroy();
      }
    }
    if (thread.streams.size === 0) return;
    const view = yield* inventory.view;
    const status = view.state.engine;
    if (status?.status !== "connected") return;
    const docker = yield* connectionFor(status).pipe(Effect.orElseSucceed(() => null));
    const rows = yield* resources.rows(status.engine.id);
    const access = yield* resources
      .access(status.engine.id)
      .pipe(Effect.orElseSucceed(() => new Map() as DockerResources.DockerAccessRows));
    const helpers = yield* resources.helpers(status.engine.id);
    const { agentProjectScope } = yield* policyFor(thread.projectId);
    const standpoint: Standpoint = {
      docker: docker as DockerEngine.DockerConnection,
      engineId: status.engine.id,
      engineSocket: status.endpoint.socketPath,
      rows,
      access,
      helpers,
      view,
      bound: { threadId: thread.threadId, projectId: thread.projectId },
      projectScope: agentProjectScope,
      isSubagent: thread.isSubagent,
      lineage,
    };
    const inspectFailClosed = Effect.fnUntraced(function* (containerId: string) {
      if (docker === null) return { ok: false as const };
      const found = yield* lookup(standpoint, "container", containerId).pipe(
        Effect.map((value) => ({ ok: true as const, value })),
        Effect.catchTags({ DockerLookupFailed: () => Effect.succeed({ ok: false as const }) }),
        Effect.orElseSucceed(() => ({ ok: false as const })),
      );
      if (!found.ok) return { ok: false as const };
      if (found.value === null) return { ok: true as const, deps: null };
      const target = found.value;
      return yield* inspectContainerDependencies(standpoint, target.json, {
        rootId: containerId,
        strict: true,
        collectVolumes: false,
      }).pipe(
        Effect.map((deps) => ({ ok: true as const, deps, found: target })),
        Effect.catchTags({ DockerLookupFailed: () => Effect.succeed({ ok: false as const }) }),
        Effect.orElseSucceed(() => ({ ok: false as const })),
      );
    });

    // Close streams that need no Docker inspect first so a slow inspect never delays teardown.
    const toInspect: Array<{
      readonly conn: ProxyConnection;
      readonly stream: TrackedStream;
      readonly kind: "ancestor" | "own";
    }> = [];
    for (const [conn, stream] of Array.from(thread.streams.entries())) {
      const standing = standingOf(standpoint, "container", {
        id: stream.containerId,
        createdAtMs: 0,
      });
      if (standing.kind === "other") {
        conn.destroy();
      } else if (standing.kind === "ancestor") {
        toInspect.push({ conn, stream, kind: "ancestor" });
      } else if (standing.kind === "own" && !stream.readOnly && !standing.row.adopted) {
        toInspect.push({ conn, stream, kind: "own" });
      }
    }
    for (const { conn, stream, kind } of toInspect) {
      const checked = yield* inspectFailClosed(stream.containerId);
      if (!checked.ok) {
        conn.destroy();
        continue;
      }
      if (checked.deps === null) continue;
      if (
        kind === "ancestor"
          ? ancestorForeignDepsRefusal(standpoint, checked.found.name, checked.deps) !== null
          : expiredAncestorOwnedUsed(lineage, thread.threadId, checked.deps).kind !== "ok"
      ) {
        conn.destroy();
      }
    }
  });

  const handleDelegationEvent = Effect.fnUntraced(function* (
    stored: Stream.Success<ReturnType<typeof eventSink.stream>>,
  ) {
    const { event } = stored;
    if (event.type === "subagent.updated") {
      const sub = event.payload;
      if (sub.origin !== "app_owned" || sub.childThreadId === null) return;
      const stillActive =
        (sub.status === "pending" || sub.status === "running" || sub.status === "waiting") &&
        sub.completedAt === null &&
        sub.result === null &&
        sub.cancelledRunId === undefined;
      if (stillActive) return;
      const candidates = boundSubagentsWithStreams();
      if (candidates.length === 0) return;
      let rootThreadId =
        bound.get(sub.childThreadId)?.rootThreadId ?? bound.get(sub.threadId)?.rootThreadId ?? null;
      if (rootThreadId === null) {
        const thread = yield* projections
          .findThread(sub.childThreadId)
          .pipe(Effect.orElseSucceed(() => null));
        rootThreadId = thread?.lineage.rootThreadId ?? null;
      }
      for (const candidate of candidates) {
        if (
          candidate.threadId === sub.childThreadId ||
          rootThreadId === null ||
          candidate.rootThreadId === rootThreadId
        ) {
          yield* teardownExpiredStreamsForThread(candidate);
        }
      }
      return;
    }
    if (event.type === "thread.archived" || event.type === "thread.deleted") {
      const candidates = boundSubagentsWithStreams();
      if (candidates.length === 0) return;
      const rootThreadId = event.payload.lineage.rootThreadId;
      for (const candidate of candidates) {
        if (candidate.threadId === event.payload.id || candidate.rootThreadId === rootThreadId) {
          yield* teardownExpiredStreamsForThread(candidate);
        }
      }
      return;
    }
    if (
      event.type === "run.updated" &&
      event.payload.status === "rolled_back" &&
      event.payload.delegatedTaskId !== undefined
    ) {
      const candidates = boundSubagentsWithStreams();
      if (candidates.length === 0) return;
      let rootThreadId = bound.get(event.payload.threadId)?.rootThreadId ?? null;
      if (rootThreadId === null) {
        const thread = yield* projections
          .findThread(event.payload.threadId)
          .pipe(Effect.orElseSucceed(() => null));
        rootThreadId = thread?.lineage.rootThreadId ?? null;
      }
      for (const candidate of candidates) {
        if (
          candidate.threadId === event.payload.threadId ||
          rootThreadId === null ||
          candidate.rootThreadId === rootThreadId
        ) {
          yield* teardownExpiredStreamsForThread(candidate);
        }
      }
    }
  });

  // Event-driven stream teardown when a delegation settles, cancels, pauses to idle, rolls back,
  // or an ancestor is archived/deleted. Zero work at rest; resubscribes with exponential backoff.
  yield* Effect.gen(function* () {
    let backoffMs = 1_000;
    let lastWarnMs: number | null = null;
    for (;;) {
      const startedAt = yield* Clock.currentTimeMillis;
      const exit = yield* Effect.exit(
        Effect.gen(function* () {
          const afterSequence = yield* eventSink.latestSequence();
          // Re-verify all open subagent streams after capturing afterSequence so no event can
          // slip between startup/resubscribe and stream delivery.
          for (const candidate of boundSubagentsWithStreams()) {
            yield* teardownExpiredStreamsForThread(candidate).pipe(
              Effect.catchCause((cause) =>
                Effect.logWarning("Could not re-verify Docker streams on resubscribe.", cause),
              ),
            );
          }
          yield* eventSink.stream({ afterSequence, reactor: "lifecycle" }).pipe(
            Stream.runForEach((stored) =>
              Effect.sync(() => {
                backoffMs = 1_000;
              }).pipe(
                Effect.andThen(handleDelegationEvent(stored)),
                Effect.catchCause((cause) =>
                  Effect.logWarning("Could not process Docker delegation teardown event.", cause),
                ),
              ),
            ),
          );
        }),
      );
      if (Exit.isSuccess(exit)) return;
      if (Cause.hasInterruptsOnly(exit.cause)) return;
      const nowMs = yield* Clock.currentTimeMillis;
      if (nowMs - startedAt >= 30_000) backoffMs = 1_000;
      if (lastWarnMs === null || nowMs - lastWarnMs >= LINEAGE_WARN_INTERVAL_MS) {
        lastWarnMs = nowMs;
        yield* Effect.logWarning(
          "Docker delegation teardown stream failed; resubscribing.",
          exit.cause,
        );
      }
      yield* Effect.sleep(Duration.millis(backoffMs));
      backoffMs = Math.min(backoffMs * 2, 30_000);
    }
  }).pipe(Effect.forkScoped);

  yield* inventory.startsToCheck.pipe(
    Stream.runForEach((start) =>
      recheckStart(start).pipe(
        Effect.catchCause((cause) => Effect.logWarning("Could not recheck a Docker start.", cause)),
      ),
    ),
    Effect.forkScoped,
  );

  // Docker can restart a `start_checked` container on its own, so the watcher runs while any
  // row or unsaved grant has it, and stops with nothing else holding it once none does.
  const checking = yield* Effect.gen(function* () {
    const changes = yield* resources.subscribeChanges;
    let hold: Scope.Closeable | null = null;
    for (;;) {
      const needed = yield* resources.anyStartChecked.pipe(
        Effect.orElseSucceed(() => hold !== null),
      );
      if (needed && hold === null) {
        hold = yield* Scope.make();
        yield* inventory.acquire.pipe(Scope.provide(hold));
      } else if (!needed && hold !== null) {
        yield* Scope.close(hold, Exit.void);
        hold = null;
      }
      yield* PubSub.takeAll(changes);
    }
  }).pipe(Effect.scoped, Effect.forkScoped);
  void checking;

  return DockerProxy.of({
    hold,
    release: releaseHolder,
    unbind,
    socketPath,
    boundSocket: (threadId) => bound.get(threadId)?.endpoint.address ?? null,
    notices: Stream.fromPubSub(notices),
    previewAdopt,
    adopt,
    releaseAdopted,
    setKeep,
    listAccess,
    previewRevoke,
    revokeAccess,
    agentActor,
    agentList,
    inspect,
    logs,
    logStream,
    containerAction,
    remove: removeResource,
    removeRecorded,
    removePlanned,
    suspendThread,
    resumeThread,
    previewThreadDeletion,
    previewProjectRemoval,
  });
});

export const layer = Layer.effect(DockerProxy, make);

/** Every agent and terminal of a thread gets its id, and its socket while Docker is on. */
export const layerAgentThreadEnvironment = Layer.effect(
  AgentThreadEnvironment.AgentThreadEnvironment,
  Effect.gen(function* () {
    const proxy = yield* DockerProxy;
    return AgentThreadEnvironment.AgentThreadEnvironment.of({
      hold: Effect.fn("AgentThreadEnvironment.hold")(function* (threadId, holder) {
        const binding = yield* proxy.hold(threadId, holder);
        return { [PortScanner.AGENT_THREAD_ENV]: threadId, ...binding?.environment };
      }),
      release: proxy.release,
    });
  }),
);
