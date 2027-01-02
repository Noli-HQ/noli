// oxlint-disable-next-line effecttsgo/node-builtin-import -- synchronous SHA-256 thread slug helper used in pure validation.
import * as NodeCrypto from "node:crypto";
import * as NodeNet from "node:net";

import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import type * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";

import { CONTAINER_C2C_MAX_TTL_MS, CONTAINER_RESERVED_PORTS } from "@noli/contracts/containers";

import { FriendEntrance } from "@noli/contracts/friends";
import {
  type MeshControllerRole,
  MeshError,
  meshControllerOffersFleetSync,
  meshOffersFleetSync,
} from "@noli/contracts/mesh";

import type { MeshContextRequest } from "./MeshContextIngress.ts";
import { meshEndpointAddress } from "./meshEndpoint.ts";
import * as MeshPaths from "./MeshPaths.ts";

const MAX_MESSAGE_BYTES = 1 << 20;
const CONTROL_TIMEOUT = "30 seconds";
const STATUS_STREAM_HANDSHAKE_TIMEOUT_MS = 30_000;
const POLICY_EVENT_BUFFER_SIZE = 256;
/** The helper's own cap on `status_wait`, kept under `CONTROL_TIMEOUT`. */
export const MAX_STATUS_WAIT_MS = 25_000;

export const MESH_DESKTOP_IPC_10 = 10;
export const MESH_C2C_API_VERSION = 1;
export const MESH_CONTAINER_SSH_API_VERSION = 1;
export const MESH_DISCOVERY_C2C_HEADER = "noli-c2c";
export const MESH_DISCOVERY_CONTAINER_SSH_HEADER = "noli-container-ssh";
export const MESH_CONTAINER_LEASE_MAX_MS = CONTAINER_C2C_MAX_TTL_MS;
export const MESH_CONTAINER_RESERVED_PORTS: ReadonlySet<number> = CONTAINER_RESERVED_PORTS;
export const CONTAINER_THREAD_SLUG_RE = /^[0-9a-f]{24}$/;
export const C2C_GRANT_ID_RE = /^[0-9a-f]{64}$/;
const ASCII_CONTROL_RE = /[\x00-\x1f\x7f]/;

/**
 * Parses `Noli-C2C` and `Noli-Container-SSH` discovery headers strictly (Mesh M4 §2.2).
 * Rejects missing, duplicated, malformed, or unsupported values.
 */
export function parseDiscoveryContainerCapabilities(
  headers: Readonly<Record<string, string | ReadonlyArray<string> | undefined>>,
): { readonly c2c: boolean; readonly containerSsh: boolean } {
  const singleExactOne = (name: string): boolean => {
    const target = name.toLowerCase();
    let found: string | undefined;
    for (const [key, raw] of Object.entries(headers)) {
      if (key.toLowerCase() !== target) continue;
      if (Array.isArray(raw)) {
        if (raw.length !== 1 || found !== undefined) return false;
        found = raw[0];
      } else if (typeof raw === "string") {
        if (found !== undefined) return false;
        found = raw;
      } else {
        return false;
      }
    }
    return found === "1";
  };
  return {
    c2c: singleExactOne(MESH_DISCOVERY_C2C_HEADER),
    containerSsh: singleExactOne(MESH_DISCOVERY_CONTAINER_SSH_HEADER),
  };
}

/** Validates a raw thread ID for JSON IPC payloads (1..512 UTF-8 bytes, no ASCII control chars, `%` allowed). */
export function validateContainerThreadId(threadId: string): string | null {
  const bytes = Buffer.byteLength(threadId, "utf8");
  if (bytes < 1 || bytes > 512) {
    return "Thread ID must be 1 to 512 UTF-8 bytes.";
  }
  if (ASCII_CONTROL_RE.test(threadId)) {
    return "Thread ID must not contain ASCII control characters.";
  }
  return null;
}

/** Validates a container application port, rejecting reserved broker/gateway/harness ports (4096, 18080-18082). */
export function validateContainerPort(port: number): string | null {
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    return `Container port ${String(port)} must be an integer between 1 and 65535.`;
  }
  if (MESH_CONTAINER_RESERVED_PORTS.has(port)) {
    return `Container port ${port} is reserved and cannot be forwarded.`;
  }
  return null;
}

/** Validates an absolute UTC lease expiry against the hard 24h ceiling (rejects over-limit, never clamps). */
export function validateContainerLease(expiresAtMs: number, nowMs: number): string | null {
  if (!Number.isFinite(expiresAtMs) || !Number.isInteger(expiresAtMs)) {
    return "Lease expires_at must be an integer Unix millisecond timestamp.";
  }
  const ttlMs = expiresAtMs - nowMs;
  if (ttlMs <= 0) {
    return "Lease expiry must be in the future.";
  }
  if (ttlMs > MESH_CONTAINER_LEASE_MAX_MS) {
    return `Lease duration (${ttlMs}ms) exceeds maximum allowed duration (${MESH_CONTAINER_LEASE_MAX_MS}ms).`;
  }
  return null;
}

export function deriveContainerThreadSlug(threadId: string): string {
  return NodeCrypto.createHash("sha256").update(threadId, "utf8").digest("hex").slice(0, 24);
}

/** The helper is not running, or its socket did not answer. Local work is unaffected. */
export class MeshHelperUnavailableError extends Schema.TaggedError<MeshHelperUnavailableError>()(
  "MeshHelperUnavailableError",
  { cause: Schema.optionalKey(Schema.Defect()) },
) {
  override get message(): string {
    return "The Noli Mesh helper is unavailable. Local projects are still available.";
  }
}

/** The helper refused the request. `detail` is its own static application text. */
export class MeshHelperRejectedError extends Schema.TaggedError<MeshHelperRejectedError>()(
  "MeshHelperRejectedError",
  { detail: Schema.String },
) {
  override get message(): string {
    return this.detail;
  }
}

export class MeshHelperProtocolError extends Schema.TaggedError<MeshHelperProtocolError>()(
  "MeshHelperProtocolError",
  { cause: Schema.optionalKey(Schema.Defect()) },
) {
  override get message(): string {
    return "The Noli Mesh helper returned an invalid control response.";
  }
}

/**
 * The paired server answered but holds no grant for this device: it revoked it or never approved
 * it. Retrying cannot help; only pairing again can.
 */
export class MeshHelperDeniedError extends Schema.TaggedError<MeshHelperDeniedError>()(
  "MeshHelperDeniedError",
  {},
) {
  override get message(): string {
    return "That server no longer lets this device in. Pair with it again.";
  }
}

/**
 * The paired server holds a grant for this device, but a chat-only one: it refuses SSH, so
 * terminals and editors cannot reach it. Pairing again would not change that.
 */
export class MeshHelperChatOnlyError extends Schema.TaggedError<MeshHelperChatOnlyError>()(
  "MeshHelperChatOnlyError",
  {},
) {
  override get message(): string {
    return "This machine allows chat only from this device.";
  }
}

/** The paired server's helper has no SSH: a Windows one from before Mesh Core 0.2.1. */
export class MeshHelperSshUnsupportedError extends Schema.TaggedError<MeshHelperSshUnsupportedError>()(
  "MeshHelperSshUnsupportedError",
  {},
) {
  override get message(): string {
    return "Noli on that machine does not serve SSH. Update it there, then try again.";
  }
}

// Mesh Core's `ErrDenied`, `ErrSSHNotGranted` and `ErrSSHUnsupported`; the control protocol has no
// error codes.
const HELPER_DENIED_TEXT = "the paired server refused this device; pair with it again";
const HELPER_SSH_NOT_GRANTED_TEXT = "the paired server does not allow SSH for this device";
const HELPER_SSH_UNSUPPORTED_TEXT = "the paired server's operating system does not support SSH";
// Mesh Core's `decodeContextResponse`: the referenced server refused this scoped request.
const HELPER_CONTEXT_DENIED_TEXT = "context request denied";
// Mesh Core's `control.go`: returned by older helpers on unrecognized ops or fields.
const HELPER_UNKNOWN_CONTROL_OPERATION_TEXT = "unknown control operation";
const HELPER_INVALID_CONTROL_REQUEST_TEXT = "invalid control request";

export type MeshControlError =
  | MeshHelperUnavailableError
  | MeshHelperRejectedError
  | MeshHelperDeniedError
  | MeshHelperChatOnlyError
  | MeshHelperSshUnsupportedError
  | MeshHelperProtocolError;

export const isUnknownControlOperation = (error: MeshControlError): boolean =>
  error._tag === "MeshHelperRejectedError" &&
  error.detail === HELPER_UNKNOWN_CONTROL_OPERATION_TEXT;

export const isUnsupportedControlError = (error: MeshControlError): boolean =>
  error._tag === "MeshHelperRejectedError" &&
  (error.detail === HELPER_UNKNOWN_CONTROL_OPERATION_TEXT ||
    error.detail === HELPER_INVALID_CONTROL_REQUEST_TEXT);

const redactMeshSecrets = (text: string): string =>
  text.replace(/tskey-[A-Za-z0-9_-]+/g, "[redacted]");

/** The error for a refusal the helper reported as `text`. */
export const helperRefusal = (text: string) =>
  text === HELPER_DENIED_TEXT
    ? new MeshHelperDeniedError({})
    : text === HELPER_SSH_NOT_GRANTED_TEXT
      ? new MeshHelperChatOnlyError({})
      : text === HELPER_SSH_UNSUPPORTED_TEXT
        ? new MeshHelperSshUnsupportedError({})
        : new MeshHelperRejectedError({ detail: redactMeshSecrets(text).slice(0, 1024) });

const MESH_ERROR_REASONS = {
  MeshHelperRejectedError: "rejected",
  MeshHelperDeniedError: "denied",
  MeshHelperChatOnlyError: "chat_only",
  MeshHelperSshUnsupportedError: "ssh_unsupported",
  MeshHelperUnavailableError: "unavailable",
  MeshHelperProtocolError: "protocol",
} as const satisfies Record<MeshControlError["_tag"], MeshError["reason"]>;

export const toMeshError = (error: MeshControlError) =>
  new MeshError({ reason: MESH_ERROR_REASONS[error._tag], detail: error.message });

const HelperPairing = Schema.Struct({
  request_id: Schema.String,
  peer_id: Schema.String,
  instance_id: Schema.String,
  name: Schema.String,
  direction: Schema.Literals(["incoming", "outgoing"]),
  code: Schema.String,
  state: Schema.String,
  expires_ms: Schema.Number,
  error: Schema.NullOr(Schema.String),
});

const HelperPeer = Schema.Struct({
  peer_id: Schema.String,
  instance_id: Schema.String,
  name: Schema.String,
  online: Schema.Boolean,
  paired: Schema.Boolean,
  transports: Schema.optionalKey(Schema.Array(Schema.Literals(["lan", "tailscale"]))),
});
export type HelperPeer = typeof HelperPeer.Type;

const HelperTailscaleStatus = Schema.Struct({
  enabled: Schema.Boolean,
  state: Schema.String,
  control_url: Schema.optionalKey(Schema.String),
  tailnet: Schema.optionalKey(Schema.String),
  auth_url: Schema.NullOr(Schema.String),
  error: Schema.NullOr(Schema.String),
});
export type HelperTailscaleStatus = typeof HelperTailscaleStatus.Type;

const HelperLanTrustedNetwork = Schema.Struct({
  id: Schema.String,
  label: Schema.String,
  subnet: Schema.String,
  added_ms: Schema.Number,
  virtual_router: Schema.optionalKey(Schema.Boolean),
});

const HelperLanNetworkCandidate = Schema.Struct({
  id: Schema.String,
  iface_name: Schema.String,
  subnet: Schema.String,
  gateway_ip: Schema.String,
  win_category: Schema.optionalKey(Schema.String),
  virtual_router: Schema.optionalKey(Schema.Boolean),
  trusted: Schema.Boolean,
  eligible: Schema.Boolean,
});

const HelperLanStatus = Schema.Struct({
  enabled: Schema.Boolean,
  state: Schema.String,
  port: Schema.optionalKey(Schema.Number),
  pairing_window_until: Schema.optionalKey(Schema.Number),
  current_networks: Schema.optionalKey(Schema.Array(HelperLanNetworkCandidate)),
  trusted_networks: Schema.optionalKey(Schema.Array(HelperLanTrustedNetwork)),
  error: Schema.NullOr(Schema.String),
});
export type HelperLanStatus = typeof HelperLanStatus.Type;

const HelperPairedServer = Schema.Struct({
  instance_id: Schema.String,
  peer_id: Schema.String,
  name: Schema.String,
});

const HelperController = Schema.Struct({
  controller_id: Schema.String,
  name: Schema.String,
  created_ms: Schema.Number,
  /** Changes whenever the controller pairs again, even with the same key. */
  generation: Schema.String,
  request_id: Schema.String,
  role: Schema.String,
});

/** The helper's control JSON (desktop_ipc 4–9). Unknown fields are ignored. */
export const HelperStatus = Schema.Struct({
  friends: Schema.optionalKey(FriendEntrance),
  share_api: Schema.optionalKey(Schema.Number),
  tailnet: Schema.optionalKey(Schema.String),
  enabled: Schema.Boolean,
  state: Schema.String,
  auth_url: Schema.NullOr(Schema.String),
  error: Schema.NullOr(Schema.String),
  instance_id: Schema.String,
  name: Schema.String,
  peers: Schema.Array(HelperPeer),
  servers: Schema.Array(HelperPairedServer),
  controllers: Schema.Array(HelperController),
  pairings: Schema.Array(HelperPairing),
  /** 1 when the helper relays scoped context requests (`context_request`); 0 or absent before that. */
  context_api: Schema.optionalKey(Schema.Number),
  /** Present when the helper reset corrupt state on startup. */
  state_reset: Schema.optionalKey(Schema.String),
  ipc_version: Schema.optionalKey(Schema.Number),
  c2c_api: Schema.optionalKey(Schema.Number),
  container_ssh_api: Schema.optionalKey(Schema.Number),
  tailscale: Schema.optionalKey(HelperTailscaleStatus),
  lan: Schema.optionalKey(HelperLanStatus),
});
export type HelperStatus = typeof HelperStatus.Type;

export const HelperContainerCapabilities = Schema.Struct({
  desktop_ipc: Schema.Number,
  c2c_api: Schema.optionalKey(Schema.Number),
  container_ssh_api: Schema.optionalKey(Schema.Number),
  broker_ready: Schema.optionalKey(Schema.Boolean),
});
export type HelperContainerCapabilities = typeof HelperContainerCapabilities.Type;

export const isHelperIpc10 = (
  value:
    | Pick<HelperStatus, "ipc_version" | "c2c_api" | "container_ssh_api">
    | HelperContainerCapabilities
    | null
    | undefined,
): boolean => {
  if (value === null || value === undefined) return false;
  if ("desktop_ipc" in value) return value.desktop_ipc >= MESH_DESKTOP_IPC_10;
  return (value.ipc_version ?? 0) >= MESH_DESKTOP_IPC_10;
};

export const helperSupportsC2c = (caps: HelperContainerCapabilities | null | undefined): boolean =>
  isHelperIpc10(caps) && caps?.c2c_api === MESH_C2C_API_VERSION;

export const helperSupportsContainerSsh = (
  caps: HelperContainerCapabilities | null | undefined,
): boolean => isHelperIpc10(caps) && caps?.container_ssh_api === MESH_CONTAINER_SSH_API_VERSION;

export const ContainerPolicyGrantStateEvent = Schema.Struct({
  event: Schema.Literal("grant_state"),
  policy_epoch: Schema.Number,
  grant_id: Schema.String,
  state: Schema.Literals(["attached", "detached", "retired"]),
  reason: Schema.String,
});
export type ContainerPolicyGrantStateEvent = typeof ContainerPolicyGrantStateEvent.Type;

export const ContainerPolicyMutationResult = Schema.Struct({
  seq: Schema.optionalKey(Schema.Number),
  state: Schema.optionalKey(Schema.String),
  expires_at: Schema.optionalKey(Schema.Number),
  ttl_ms: Schema.optionalKey(Schema.Number),
});
export type ContainerPolicyMutationResult = typeof ContainerPolicyMutationResult.Type;

export interface ContainerPolicyBrokerStateInput {
  readonly ready: boolean;
  readonly meshBrokerApi: number;
  readonly c2c: boolean;
  readonly containerSsh: boolean;
}

export interface ContainerPolicyC2CRegisterInput {
  readonly direction: "outbound" | "inbound";
  readonly targetPeerId: string;
  readonly sourceGeneration?: number | undefined;
  readonly targetGeneration?: number | undefined;
  readonly grant: {
    readonly grantId: string;
    readonly sourcePeerId: string;
    readonly sourceThreadId: string;
    readonly targetThreadId: string;
    readonly targetPort: number;
    readonly expiresAtMs: number;
  };
}

export interface ContainerPolicyEditorRegisterInput {
  readonly grantId: string;
  readonly direction: "outbound" | "inbound" | "local";
  readonly sourcePeerId: string;
  readonly targetPeerId: string;
  readonly targetThreadId: string;
  readonly targetSlug: string;
  readonly targetGeneration?: number | undefined;
  readonly expiresAtMs: number;
}

export interface ContainerPolicyGrantRenewInput {
  readonly grantId: string;
  readonly expiresAtMs: number;
}

export interface ContainerPolicyGrantRevokeInput {
  readonly grantId: string;
}

export interface ContainerPolicyAttachmentInvalidateInput {
  readonly threadId: string;
  readonly generation: number;
}

export interface ContainerPolicySession {
  readonly policyEpoch: number;
  readonly events: Stream.Stream<ContainerPolicyGrantStateEvent, MeshControlError>;
  readonly closed: Effect.Effect<void>;
  readonly close: Effect.Effect<void>;
  readonly brokerState: (
    input: ContainerPolicyBrokerStateInput,
  ) => Effect.Effect<ContainerPolicyMutationResult, MeshControlError>;
  readonly c2cRegister: (
    input: ContainerPolicyC2CRegisterInput,
  ) => Effect.Effect<ContainerPolicyMutationResult, MeshControlError>;
  readonly editorRegister: (
    input: ContainerPolicyEditorRegisterInput,
  ) => Effect.Effect<ContainerPolicyMutationResult, MeshControlError>;
  readonly grantRenew: (
    input: ContainerPolicyGrantRenewInput,
  ) => Effect.Effect<ContainerPolicyMutationResult, MeshControlError>;
  readonly grantRevoke: (
    input: ContainerPolicyGrantRevokeInput,
  ) => Effect.Effect<ContainerPolicyMutationResult, MeshControlError>;
  readonly attachmentInvalidate: (
    input: ContainerPolicyAttachmentInvalidateInput,
  ) => Effect.Effect<ContainerPolicyMutationResult, MeshControlError>;
}

export interface SshContainerDialResult {
  readonly socket: NodeNet.Socket;
  readonly targetSlug: string;
  readonly instanceId: string;
  readonly containerSshApi: number;
}

export const isHelperIpc9 = (
  status: Pick<HelperStatus, "ipc_version" | "tailscale" | "lan">,
): boolean =>
  (status.ipc_version ?? 8) >= 9 || status.tailscale !== undefined || status.lan !== undefined;

/**
 * Authoritative Tailscale transport check: on IPC 9 only `tailscale.state === "online"` counts
 * (LAN-only online fails closed); legacy IPC 8 falls back to aggregate `state === "online"`.
 */
export const isTailscaleTransportOnline = (status: HelperStatus | null | undefined): boolean => {
  if (!status?.enabled) return false;
  if (isHelperIpc9(status)) return status.tailscale?.state === "online";
  return status.state === "online";
};

/**
 * Authoritative Tailscale reachability for one peer: on IPC 9 requires `"tailscale"` in
 * `peer.transports` (absent/LAN-only fails closed); legacy IPC 8 falls back to `peer.online`.
 */
export const isPeerTailscaleOnline = (
  status: Pick<HelperStatus, "ipc_version" | "tailscale" | "lan">,
  peer: HelperPeer,
): boolean => {
  if (!peer.online) return false;
  if (isHelperIpc9(status)) return peer.transports?.includes("tailscale") === true;
  return true;
};

/** `status_wait`'s answer: `status` is null when the wait timed out unchanged. */
const HelperStatusWait = Schema.Struct({ seq: Schema.Number, status: Schema.NullOr(HelperStatus) });
export type HelperStatusWait = typeof HelperStatusWait.Type;

/** A reconstructed status snapshot delivered by `status_stream`. */
export interface HelperStatusUpdate {
  readonly seq: number;
  readonly status: HelperStatus;
}

const listPatchSchema = <S extends Schema.Top>(item: S) =>
  Schema.Struct({
    upsert: Schema.optionalKey(Schema.Array(item)),
    remove: Schema.optionalKey(Schema.Array(Schema.String)),
  });

/** Incremental delta payload emitted by `status_stream` (`desktop_ipc: 8–9`). */
export const HelperStatusChanges = Schema.Struct({
  friends: Schema.optionalKey(Schema.NullOr(FriendEntrance)),
  share_api: Schema.optionalKey(Schema.Number),
  tailnet: Schema.optionalKey(Schema.String),
  enabled: Schema.optionalKey(Schema.Boolean),
  state: Schema.optionalKey(Schema.String),
  auth_url: Schema.optionalKey(Schema.NullOr(Schema.String)),
  error: Schema.optionalKey(Schema.NullOr(Schema.String)),
  instance_id: Schema.optionalKey(Schema.String),
  name: Schema.optionalKey(Schema.String),
  peers: Schema.optionalKey(listPatchSchema(HelperPeer)),
  servers: Schema.optionalKey(listPatchSchema(HelperPairedServer)),
  controllers: Schema.optionalKey(listPatchSchema(HelperController)),
  pairings: Schema.optionalKey(listPatchSchema(HelperPairing)),
  context_api: Schema.optionalKey(Schema.Number),
  state_reset: Schema.optionalKey(Schema.String),
  ipc_version: Schema.optionalKey(Schema.Number),
  c2c_api: Schema.optionalKey(Schema.Number),
  container_ssh_api: Schema.optionalKey(Schema.Number),
  tailscale: Schema.optionalKey(HelperTailscaleStatus),
  lan: Schema.optionalKey(HelperLanStatus),
});
export type HelperStatusChanges = typeof HelperStatusChanges.Type;

const StatusStreamFrame = Schema.Union([
  Schema.Struct({
    type: Schema.Literal("snapshot"),
    seq: Schema.Number,
    status: HelperStatus,
  }),
  Schema.Struct({
    type: Schema.Literal("delta"),
    seq: Schema.Number,
    base_seq: Schema.Number,
    changes: HelperStatusChanges,
  }),
]);

export const HelperForward = Schema.Struct({
  instance_id: Schema.String,
  port: Schema.Int.check(Schema.isGreaterThanOrEqualTo(1), Schema.isLessThanOrEqualTo(65535)),
});
export type HelperForward = typeof HelperForward.Type;

const compareCodeUnits = (a: string, b: string) => (a < b ? -1 : a > b ? 1 : 0);

const applyKeyedListPatch = <T>(
  prev: ReadonlyArray<T>,
  patch:
    | { readonly upsert?: ReadonlyArray<T>; readonly remove?: ReadonlyArray<string> }
    | undefined,
  keyOf: (item: T) => string,
): ReadonlyArray<T> => {
  if (patch === undefined) return prev;
  const byKey = new Map<string, T>();
  for (const item of prev) byKey.set(keyOf(item), item);
  if (patch.remove !== undefined) {
    for (const key of patch.remove) byKey.delete(key);
  }
  if (patch.upsert !== undefined) {
    for (const item of patch.upsert) byKey.set(keyOf(item), item);
  }
  return [...byKey.entries()].sort(([a], [b]) => compareCodeUnits(a, b)).map(([, item]) => item);
};

const normalizeTailscaleStatus = (ts: HelperTailscaleStatus): HelperTailscaleStatus => ({
  enabled: ts.enabled,
  state: ts.state,
  ...(ts.control_url ? { control_url: ts.control_url } : {}),
  ...(ts.tailnet ? { tailnet: ts.tailnet } : {}),
  auth_url: ts.auth_url,
  error: ts.error,
});

const normalizeLanStatus = (lan: HelperLanStatus): HelperLanStatus => ({
  enabled: lan.enabled,
  state: lan.state,
  ...(lan.port ? { port: lan.port } : {}),
  ...(lan.pairing_window_until ? { pairing_window_until: lan.pairing_window_until } : {}),
  ...(lan.current_networks && lan.current_networks.length > 0
    ? { current_networks: lan.current_networks }
    : {}),
  ...(lan.trusted_networks && lan.trusted_networks.length > 0
    ? { trusted_networks: lan.trusted_networks }
    : {}),
  error: lan.error,
});

/**
 * Applies a `status_stream` delta onto `prev`, matching Go's `omitempty` representation and sorted
 * list ordering so reconstructed snapshots compare structurally equal to full snapshots.
 * Returns `null` when the delta violates the negotiated protocol version or key invariants so the
 * caller forces a clean snapshot resync.
 */
export const applyHelperStatusDelta = (
  prev: HelperStatus,
  changes: HelperStatusChanges,
  negotiatedIpc: number = isHelperIpc9(prev) ? Math.max(9, prev.ipc_version ?? 9) : 8,
): HelperStatus | null => {
  if (Object.hasOwn(changes, "ipc_version") && changes.ipc_version !== prev.ipc_version) {
    return null;
  }
  const peerKeyOf = (item: HelperPeer) => (negotiatedIpc >= 9 ? item.instance_id : item.peer_id);
  if (changes.peers !== undefined) {
    if (changes.peers.remove?.some((key) => key.length === 0)) return null;
    if (changes.peers.upsert?.some((item) => peerKeyOf(item).length === 0)) return null;
  }
  const friends = Object.hasOwn(changes, "friends") ? (changes.friends ?? undefined) : prev.friends;
  const rawShareApi = Object.hasOwn(changes, "share_api") ? changes.share_api : prev.share_api;
  const shareApi = rawShareApi === undefined || rawShareApi === 0 ? undefined : rawShareApi;
  const rawTailnet = Object.hasOwn(changes, "tailnet") ? changes.tailnet : prev.tailnet;
  const tailnet = rawTailnet === undefined || rawTailnet === "" ? undefined : rawTailnet;
  const contextApi = Object.hasOwn(changes, "context_api") ? changes.context_api : prev.context_api;
  const c2cApi = Object.hasOwn(changes, "c2c_api") ? changes.c2c_api : prev.c2c_api;
  const containerSshApi = Object.hasOwn(changes, "container_ssh_api")
    ? changes.container_ssh_api
    : prev.container_ssh_api;
  const rawStateReset = Object.hasOwn(changes, "state_reset")
    ? changes.state_reset
    : prev.state_reset;
  const stateReset =
    rawStateReset === undefined || rawStateReset === "" ? undefined : rawStateReset;
  const tailscale = Object.hasOwn(changes, "tailscale")
    ? changes.tailscale !== undefined
      ? normalizeTailscaleStatus(changes.tailscale)
      : undefined
    : prev.tailscale;
  const lan = Object.hasOwn(changes, "lan")
    ? changes.lan !== undefined
      ? normalizeLanStatus(changes.lan)
      : undefined
    : prev.lan;

  return {
    ...(friends === undefined ? {} : { friends }),
    ...(shareApi === undefined ? {} : { share_api: shareApi }),
    ...(tailnet === undefined ? {} : { tailnet }),
    enabled: changes.enabled ?? prev.enabled,
    state: changes.state ?? prev.state,
    auth_url: Object.hasOwn(changes, "auth_url") ? (changes.auth_url ?? null) : prev.auth_url,
    error: Object.hasOwn(changes, "error") ? (changes.error ?? null) : prev.error,
    instance_id: changes.instance_id ?? prev.instance_id,
    name: changes.name ?? prev.name,
    peers: applyKeyedListPatch(prev.peers, changes.peers, peerKeyOf),
    servers: applyKeyedListPatch(prev.servers, changes.servers, (item) => item.instance_id),
    controllers: applyKeyedListPatch(
      prev.controllers,
      changes.controllers,
      (item) => item.controller_id,
    ),
    pairings: applyKeyedListPatch(prev.pairings, changes.pairings, (item) => item.request_id),
    ...(contextApi === undefined ? {} : { context_api: contextApi }),
    ...(stateReset === undefined ? {} : { state_reset: stateReset }),
    ...(prev.ipc_version === undefined ? {} : { ipc_version: prev.ipc_version }),
    ...(c2cApi === undefined ? {} : { c2c_api: c2cApi }),
    ...(containerSshApi === undefined ? {} : { container_ssh_api: containerSshApi }),
    ...(tailscale === undefined ? {} : { tailscale }),
    ...(lan === undefined ? {} : { lan }),
  };
};

export type HelperRequest =
  | { readonly op: "friends_on"; readonly public_name: string }
  | { readonly op: "friends_off"; readonly public_name?: string }
  | {
      readonly op:
        | "status"
        | "enable"
        | "login"
        | "disconnect"
        | "logout"
        | "discover"
        | "lan_discover"
        | "tailscale_sign_out"
        | "lan_pairing_window_close";
    }
  | { readonly op: "set_control_server"; readonly control_url: string }
  | { readonly op: "enable_with_auth_key"; readonly auth_key: string }
  | { readonly op: "lan_set_enabled"; readonly enabled: boolean }
  | { readonly op: "lan_trust_network"; readonly network_id: string; readonly label?: string }
  | { readonly op: "lan_forget_network"; readonly network_id: string }
  | { readonly op: "lan_pairing_window_open"; readonly duration_ms?: number }
  | { readonly op: "pair_start"; readonly peer_id: string }
  | { readonly op: "pair_start"; readonly instance_id: string }
  | {
      readonly op: "pair_confirm" | "pair_reject";
      readonly request_id: string;
    }
  | { readonly op: "pair_approve"; readonly request_id: string; readonly role: MeshControllerRole }
  | {
      readonly op: "set_role";
      readonly controller_id: string;
      readonly role: MeshControllerRole;
    }
  | { readonly op: "revoke"; readonly controller_id: string }
  | { readonly op: "forget"; readonly instance_id: string };

const ControlResponse = Schema.fromJsonString(
  Schema.Union([
    Schema.Struct({ ok: Schema.Literal(true), value: Schema.Unknown }),
    Schema.Struct({ ok: Schema.Literal(false), error: Schema.String }),
  ]),
);
const decodeControlResponse = Schema.decodeUnknownEffect(ControlResponse);
const decodeControlResponseExit = Schema.decodeUnknownExit(ControlResponse);
const decodeStatus = Schema.decodeUnknownEffect(HelperStatus);
const decodePairing = Schema.decodeUnknownEffect(HelperPairing);
const decodeSshInfo = Schema.decodeUnknownEffect(Schema.Struct({ host_key: Schema.String }));
const decodeStatusWait = Schema.decodeUnknownEffect(HelperStatusWait);
const decodeStatusStreamFrameExit = Schema.decodeUnknownExit(StatusStreamFrame);
const decodeDialReply = Schema.decodeUnknownEffect(Schema.Struct({ forwarded: Schema.Boolean }));
const decodeForward = Schema.decodeUnknownEffect(HelperForward);
const decodeForwardList = Schema.decodeUnknownEffect(Schema.Array(HelperForward));
const decodeContainerCapabilities = Schema.decodeUnknownEffect(HelperContainerCapabilities);
const decodePolicyHandshake = Schema.decodeUnknownEffect(
  Schema.Struct({ policy_epoch: Schema.Number }),
);
const decodePolicyMutationResult = Schema.decodeUnknownEffect(ContainerPolicyMutationResult);
const decodeGrantStateEventExit = Schema.decodeUnknownExit(
  Schema.fromJsonString(ContainerPolicyGrantStateEvent),
);
const encodeJsonUnknown = Schema.encodeEffect(Schema.fromJsonString(Schema.Unknown));
const decodeSshContainerDialAck = Schema.decodeUnknownEffect(
  Schema.Struct({
    instance_id: Schema.String,
    target_slug: Schema.String,
    container_ssh_api: Schema.Number,
  }),
);

export type DialLane = "control" | "bulk";

export type DialOptions =
  | {
      /**
       * The stream is bridged to something other than this server, such as a loopback port any
       * local program can open. The paired server then grants nothing on this device's identity
       * alone over it. Forwarded streams always stay off the control mux lane.
       */
      readonly forwarded: true;
      readonly lane?: "bulk";
    }
  | {
      readonly forwarded: false;
      readonly lane?: DialLane;
    };

export interface StatusStreamOptions {
  /** Invoked synchronously for every decoded/folded frame before the `sliding(1)` buffer. */
  readonly onFrame?: (update: HelperStatusUpdate) => void;
}

export class MeshControl extends Context.Service<
  MeshControl,
  {
    readonly request: (request: HelperRequest) => Effect.Effect<unknown, MeshControlError>;
    readonly status: Effect.Effect<HelperStatus, MeshControlError>;
    /** Like `status`, after the helper applied `request` (login, discover). */
    readonly statusAfter: (request: HelperRequest) => Effect.Effect<HelperStatus, MeshControlError>;
    readonly startPairing: (
      target: string | { readonly peerId?: string; readonly instanceId?: string },
    ) => Effect.Effect<typeof HelperPairing.Type, MeshControlError>;
    /**
     * One authenticated stream to a paired server. The helper pins the server's key and enforces
     * the grant; this never names a network address. The caller owns the paused socket. A helper
     * that does not echo `forwarded` as asked is refused, so a forwarded stream is never unmarked.
     */
    readonly dial: (
      instanceId: string,
      options: DialOptions,
    ) => Effect.Effect<NodeNet.Socket, MeshControlError>;
    /** The SSH host key a paired server's helper serves, checked by the helper against its pin. */
    readonly sshInfo: (instanceId: string) => Effect.Effect<string, MeshControlError>;
    readonly shareDial: (instanceId: string) => Effect.Effect<NodeNet.Socket, MeshControlError>;
    /**
     * Like `dial`, to the paired server's SSH service. A chat-only grant refuses it, and so does a
     * Windows helper from before Mesh Core 0.2.1.
     */
    readonly sshDial: (instanceId: string) => Effect.Effect<NodeNet.Socket, MeshControlError>;
    /**
     * The status once its sequence number differs from `afterSeq` (0 answers at once), or
     * `status: null` with `seq: afterSeq` when `timeoutMs` (at most 25 s) passed unchanged.
     */
    readonly statusWait: (
      afterSeq: number,
      timeoutMs: number,
    ) => Effect.Effect<HelperStatusWait, MeshControlError>;
    /**
     * Persistent NDJSON `status_stream` (`desktop_ipc: 8`): folds incremental deltas in the
     * socket handler and keeps only the latest complete snapshot in a `sliding(1)` buffer.
     */
    readonly statusStream: (
      options?: StatusStreamOptions,
    ) => Stream.Stream<HelperStatusUpdate, MeshControlError>;
    /** Opens (or reuses) a helper-owned loopback forwarder (`desktop_ipc: 7`). */
    readonly forwardOpen: (instanceId: string) => Effect.Effect<number, MeshControlError>;
    /** Closes a helper-owned loopback forwarder (`desktop_ipc: 7`). */
    readonly forwardClose: (instanceId: string) => Effect.Effect<void, MeshControlError>;
    /** Lists active helper-owned loopback forwarders (`desktop_ipc: 7`). */
    readonly forwardList: Effect.Effect<ReadonlyArray<HelperForward>, MeshControlError>;
    /**
     * One scoped request to the server with this instance id, answered by its context endpoint.
     * Needs no pairing or tunnel; that server authorizes the request by the reference it names.
     * Interrupting it closes the socket, which cancels the request on both machines.
     */
    readonly contextRequest: (
      instanceId: string,
      payload: MeshContextRequest,
    ) => Effect.Effect<unknown, MeshControlError>;
    /** Queries local IPC 10 container capabilities (`desktop_ipc: 10`, `c2c_api`, `container_ssh_api`, `broker_ready`). */
    readonly containerCapabilities?: () => Effect.Effect<
      HelperContainerCapabilities,
      MeshControlError
    >;
    /** Opens the single-owner IPC 10 `container_policy` NDJSON session with `policy_epoch` and `grant_state` stream. */
    readonly openContainerPolicy?: () => Effect.Effect<
      ContainerPolicySession,
      MeshControlError,
      Scope.Scope
    >;
    /** IPC 10 `c2c_register` mutation sent on an active `container_policy` session. */
    readonly c2cRegister?: (
      session: ContainerPolicySession,
      input: ContainerPolicyC2CRegisterInput,
    ) => Effect.Effect<ContainerPolicyMutationResult, MeshControlError>;
    /** IPC 10 `editor_register` mutation sent on an active `container_policy` session. */
    readonly editorRegister?: (
      session: ContainerPolicySession,
      input: ContainerPolicyEditorRegisterInput,
    ) => Effect.Effect<ContainerPolicyMutationResult, MeshControlError>;
    /** IPC 10 `grant_renew` mutation sent on an active `container_policy` session. */
    readonly grantRenew?: (
      session: ContainerPolicySession,
      input: ContainerPolicyGrantRenewInput,
    ) => Effect.Effect<ContainerPolicyMutationResult, MeshControlError>;
    /** IPC 10 `grant_revoke` mutation sent on an active `container_policy` session. */
    readonly grantRevoke?: (
      session: ContainerPolicySession,
      input: ContainerPolicyGrantRevokeInput,
    ) => Effect.Effect<ContainerPolicyMutationResult, MeshControlError>;
    /** IPC 10 `broker_state` mutation sent on an active `container_policy` session. */
    readonly brokerState?: (
      session: ContainerPolicySession,
      input: ContainerPolicyBrokerStateInput,
    ) => Effect.Effect<ContainerPolicyMutationResult, MeshControlError>;
    /** IPC 10 `attachment_invalidate` mutation sent on an active `container_policy` session. */
    readonly attachmentInvalidate?: (
      session: ContainerPolicySession,
      input: ContainerPolicyAttachmentInvalidateInput,
    ) => Effect.Effect<ContainerPolicyMutationResult, MeshControlError>;
    /** IPC 10 `ssh_container_dial` with strict 24-hex `thread_slug` and explicit binding ACK (never falls back to `ssh_dial`). */
    readonly sshContainerDial?: (input: {
      readonly instanceId: string;
      readonly threadSlug: string;
    }) => Effect.Effect<SshContainerDialResult, MeshControlError>;
    /** Local self host-key query (`ssh_info` with self `instance_id`), working even when Mesh networking is off. */
    readonly sshInfoSelf?: (
      selfInstanceId?: string,
    ) => Effect.Effect<{ readonly instanceId: string; readonly hostKey: string }, MeshControlError>;
  }
>()("noli/mesh/MeshControl") {}

/**
 * Sends one request line and reads the response line. Bytes after that line belong to the
 * tunnel a dial opened, so they are pushed back for whoever takes the socket.
 */
const exchange = (address: string, request: object, keepOpen: boolean) =>
  Effect.callback<
    {
      readonly line: string;
      readonly socket: NodeNet.Socket;
      readonly handoffState?: { closed: boolean; error: unknown; detach: () => void } | undefined;
    },
    MeshControlError
  >((resume) => {
    const socket = NodeNet.createConnection(address);
    let received = Buffer.alloc(0);
    const fail = (cause: unknown) => {
      socket.destroy();
      resume(Effect.fail(new MeshHelperUnavailableError({ cause })));
    };
    const onData = (chunk: Buffer) => {
      received = Buffer.concat([received, chunk]);
      const newline = received.indexOf(0x0a);
      if (newline < 0) {
        if (received.length > MAX_MESSAGE_BYTES) {
          socket.destroy();
          resume(Effect.fail(new MeshHelperProtocolError({})));
        }
        return;
      }
      socket.off("data", onData);
      socket.off("error", fail);
      socket.off("close", fail);
      socket.pause();
      let handoffState: { closed: boolean; error: unknown; detach: () => void } | undefined;
      if (keepOpen) {
        const state = {
          closed: false,
          error: undefined as unknown,
          detach: () => {
            socket.off("error", onHandoffError);
            socket.off("end", onHandoffClose);
            socket.off("close", onHandoffClose);
          },
        };
        const onHandoffError = (err: Error) => {
          state.closed = true;
          state.error = err;
        };
        const onHandoffClose = () => {
          state.closed = true;
        };
        // Keep an error/close guard attached across async JSON decode so early resets never throw uncaught.
        socket.on("error", onHandoffError);
        socket.once("end", onHandoffClose);
        socket.once("close", onHandoffClose);
        handoffState = state;
      }
      const rest = received.subarray(newline + 1);
      if (rest.length > 0) socket.unshift(rest);
      if (!keepOpen) socket.destroy();
      resume(
        Effect.succeed({
          line: received.subarray(0, newline).toString("utf8"),
          socket,
          handoffState,
        }),
      );
    };
    socket.once("connect", () => socket.write(`${JSON.stringify(request)}\n`));
    socket.on("data", onData);
    socket.once("error", fail);
    socket.once("close", fail);
    return Effect.sync(() => socket.destroy());
  });

const make = Effect.gen(function* () {
  const paths = yield* MeshPaths.MeshPaths;
  let observedIpcVersion: number | null = null;
  let explicitLegacyIpc = false;
  const resetObservedIpc = () => {
    observedIpcVersion = null;
    explicitLegacyIpc = false;
  };
  const noteStatusIpc = (status: HelperStatus) => {
    if (status.ipc_version !== undefined) {
      observedIpcVersion = status.ipc_version;
      explicitLegacyIpc = status.ipc_version < MESH_DESKTOP_IPC_10;
      return;
    }
    // Earlier IPC 10 helpers omit `ipc_version` in `status` and advertise IPC 10 via
    // `container_capabilities`; never downgrade a probed >= 10 back to 8/9.
    if (observedIpcVersion !== null && observedIpcVersion >= MESH_DESKTOP_IPC_10) {
      return;
    }
    observedIpcVersion = isHelperIpc9(status) ? 9 : 8;
  };

  const call = Effect.fn("MeshControl.call")(function* (request: object, keepOpen: boolean) {
    const { line, socket, handoffState } = yield* meshEndpointAddress(paths.controlPath).pipe(
      Effect.mapError((cause) => new MeshHelperUnavailableError({ cause })),
      Effect.flatMap((address) => exchange(address, request, keepOpen)),
      Effect.timeoutOrElse({
        duration: CONTROL_TIMEOUT,
        orElse: () => Effect.fail(new MeshHelperUnavailableError({})),
      }),
      Effect.tapError((err) =>
        Effect.sync(() => {
          if (err._tag === "MeshHelperUnavailableError") resetObservedIpc();
        }),
      ),
    );
    const response = yield* decodeControlResponse(line).pipe(
      Effect.mapError((cause) => new MeshHelperProtocolError({ cause })),
      Effect.tapError(() =>
        Effect.sync(() => {
          handoffState?.detach();
          socket.destroy();
        }),
      ),
    );
    if (!response.ok) {
      handoffState?.detach();
      socket.destroy();
      return yield* helperRefusal(response.error);
    }
    return { value: response.value, socket, handoffState };
  });

  const request: MeshControl["Service"]["request"] = (input) =>
    call(input, false).pipe(Effect.map((response) => response.value));

  const statusAfter: MeshControl["Service"]["statusAfter"] = (input) =>
    request(input).pipe(
      Effect.flatMap(decodeStatus),
      Effect.tap((st) => Effect.sync(() => noteStatusIpc(st))),
      Effect.catchTags({
        SchemaError: (cause) => Effect.fail(new MeshHelperProtocolError({ cause })),
      }),
    );

  // Probe `container_capabilities` unless the helper explicitly declared `ipc_version < 10`
  // or already rejected `container_capabilities` as unsupported (Noli Rule #7 capability gating).
  const probeContainerCapabilities = Effect.fnUntraced(function* () {
    if (observedIpcVersion === null) {
      yield* statusAfter({ op: "status" });
    }
    if (explicitLegacyIpc) {
      return yield* new MeshHelperRejectedError({
        detail: "Noli Mesh helper does not advertise desktop IPC 10 container support.",
      });
    }
    const { value } = yield* call({ op: "container_capabilities" }, false).pipe(
      Effect.catchIf(isUnsupportedControlError, () => {
        observedIpcVersion = Math.min(observedIpcVersion ?? 8, 9);
        explicitLegacyIpc = true;
        return Effect.fail(
          new MeshHelperRejectedError({
            detail: "Noli Mesh helper does not advertise desktop IPC 10 container support.",
          }),
        );
      }),
    );
    const caps = yield* decodeContainerCapabilities(value).pipe(
      Effect.mapError((cause) => new MeshHelperProtocolError({ cause })),
    );
    observedIpcVersion = caps.desktop_ipc;
    explicitLegacyIpc = caps.desktop_ipc < MESH_DESKTOP_IPC_10;
    return caps;
  });

  // Never send IPC 10 container ops to an IPC 8/9 helper (Noli Rule #7 capability gating).
  const requireHelperIpc10 = Effect.fnUntraced(function* () {
    if (observedIpcVersion === null) {
      yield* statusAfter({ op: "status" });
    }
    if ((observedIpcVersion ?? 0) >= MESH_DESKTOP_IPC_10) {
      return;
    }
    if (!explicitLegacyIpc) {
      yield* probeContainerCapabilities();
    }
    if ((observedIpcVersion ?? 0) < MESH_DESKTOP_IPC_10) {
      return yield* new MeshHelperRejectedError({
        detail: "Noli Mesh helper does not advertise desktop IPC 10 container support.",
      });
    }
  });

  return MeshControl.of({
    request,
    status: statusAfter({ op: "status" }),
    statusAfter,
    startPairing: Effect.fn("MeshControl.startPairing")(function* (target) {
      const payload: HelperRequest =
        typeof target === "string"
          ? { op: "pair_start", peer_id: target }
          : target.instanceId !== undefined && target.instanceId.length > 0
            ? { op: "pair_start", instance_id: target.instanceId }
            : { op: "pair_start", peer_id: target.peerId ?? "" };
      return yield* request(payload).pipe(
        Effect.flatMap(decodePairing),
        Effect.catchTags({
          SchemaError: (cause) => Effect.fail(new MeshHelperProtocolError({ cause })),
        }),
      );
    }),
    dial: Effect.fn("MeshControl.dial")(function* (instanceId, options) {
      const sendDial = (withLane: boolean) =>
        call(
          {
            op: "dial",
            instance_id: instanceId,
            forwarded: options.forwarded,
            ...(withLane && !options.forwarded && options.lane !== undefined
              ? { lane: options.lane }
              : {}),
          },
          true,
        );
      const { value, socket, handoffState } = yield* sendDial(true).pipe(
        Effect.catchTags({
          MeshHelperRejectedError: (error) =>
            !options.forwarded &&
            options.lane !== undefined &&
            error.detail === HELPER_INVALID_CONTROL_REQUEST_TEXT
              ? sendDial(false)
              : Effect.fail(error),
        }),
      );
      const echoed = yield* decodeDialReply(value).pipe(Effect.option);
      handoffState?.detach();
      if (Option.isNone(echoed) || echoed.value.forwarded !== options.forwarded) {
        socket.destroy();
        return yield* new MeshHelperProtocolError({});
      }
      return socket;
    }),
    sshInfo: Effect.fn("MeshControl.sshInfo")(function* (instanceId) {
      const { value } = yield* call({ op: "ssh_info", instance_id: instanceId }, false);
      return (yield* decodeSshInfo(value).pipe(
        Effect.mapError((cause) => new MeshHelperProtocolError({ cause })),
      )).host_key;
    }),
    shareDial: Effect.fn("MeshControl.shareDial")(function* (instanceId) {
      const { socket, handoffState } = yield* call(
        { op: "share_dial", instance_id: instanceId },
        true,
      );
      handoffState?.detach();
      return socket;
    }),
    sshDial: Effect.fn("MeshControl.sshDial")(function* (instanceId) {
      const { socket, handoffState } = yield* call(
        { op: "ssh_dial", instance_id: instanceId },
        true,
      );
      handoffState?.detach();
      return socket;
    }),
    statusWait: Effect.fn("MeshControl.statusWait")(function* (afterSeq, timeoutMs) {
      const timeout = Math.min(Math.max(0, Math.floor(timeoutMs)), MAX_STATUS_WAIT_MS);
      const { value } = yield* call(
        { op: "status_wait", after_seq: afterSeq, timeout_ms: timeout },
        false,
      );
      const result = yield* decodeStatusWait(value).pipe(
        Effect.mapError((cause) => new MeshHelperProtocolError({ cause })),
      );
      if (result.status !== null) {
        noteStatusIpc(result.status);
      }
      return result;
    }),
    statusStream: (options) =>
      Stream.callback<HelperStatusUpdate, MeshControlError>(
        (queue) =>
          Effect.gen(function* () {
            const address = yield* meshEndpointAddress(paths.controlPath).pipe(
              Effect.mapError((cause) => new MeshHelperUnavailableError({ cause })),
            );
            yield* Effect.acquireRelease(
              Effect.sync(() => {
                const socket = NodeNet.createConnection(address);
                let received: Buffer = Buffer.alloc(0);
                let currentSeq = 0;
                let currentStatus: HelperStatus | null = null;
                let negotiatedIpc = 8;
                let settled = false;

                const finishWithError = (error: MeshControlError) => {
                  if (settled) return;
                  settled = true;
                  if (error._tag === "MeshHelperUnavailableError") resetObservedIpc();
                  socket.setTimeout(0);
                  socket.destroy();
                  Queue.failCauseUnsafe(queue, Cause.fail(error));
                };

                const onLine = (line: string) => {
                  const envelope = decodeControlResponseExit(line);
                  if (Exit.isFailure(envelope)) {
                    finishWithError(new MeshHelperProtocolError({ cause: envelope.cause }));
                    return;
                  }
                  if (!envelope.value.ok) {
                    finishWithError(helperRefusal(envelope.value.error));
                    return;
                  }
                  const frame = decodeStatusStreamFrameExit(envelope.value.value);
                  if (Exit.isFailure(frame)) {
                    finishWithError(new MeshHelperProtocolError({ cause: frame.cause }));
                    return;
                  }
                  const payload = frame.value;
                  let nextStatus: HelperStatus;
                  if (payload.type === "snapshot") {
                    if (currentStatus === null) {
                      if (payload.seq < 1) {
                        finishWithError(new MeshHelperProtocolError({}));
                        return;
                      }
                      socket.setTimeout(0);
                    } else if (payload.seq <= currentSeq) {
                      finishWithError(new MeshHelperProtocolError({}));
                      return;
                    }
                    nextStatus = payload.status;
                    negotiatedIpc = isHelperIpc9(payload.status)
                      ? Math.max(9, payload.status.ipc_version ?? 9)
                      : 8;
                  } else {
                    if (
                      currentStatus === null ||
                      payload.base_seq !== currentSeq ||
                      payload.seq <= payload.base_seq
                    ) {
                      finishWithError(new MeshHelperProtocolError({}));
                      return;
                    }
                    const folded = applyHelperStatusDelta(
                      currentStatus,
                      payload.changes,
                      negotiatedIpc,
                    );
                    if (folded === null) {
                      finishWithError(new MeshHelperProtocolError({}));
                      return;
                    }
                    nextStatus = folded;
                  }
                  currentSeq = payload.seq;
                  currentStatus = nextStatus;
                  noteStatusIpc(nextStatus);
                  const update: HelperStatusUpdate = { seq: payload.seq, status: nextStatus };
                  options?.onFrame?.(update);
                  Queue.offerUnsafe(queue, update);
                };

                const onData = (chunk: Buffer) => {
                  if (settled) return;
                  received = received.length === 0 ? chunk : Buffer.concat([received, chunk]);
                  let offset = 0;
                  while (!settled) {
                    const newline = received.indexOf(0x0a, offset);
                    if (newline < 0) break;
                    if (newline - offset > MAX_MESSAGE_BYTES) {
                      finishWithError(new MeshHelperProtocolError({}));
                      return;
                    }
                    const line = received.subarray(offset, newline).toString("utf8");
                    offset = newline + 1;
                    onLine(line);
                  }
                  if (settled) return;
                  if (offset >= received.length) {
                    received = Buffer.alloc(0);
                    return;
                  }
                  if (offset > 0) {
                    received = Buffer.from(received.subarray(offset));
                  }
                  if (received.length > MAX_MESSAGE_BYTES) {
                    finishWithError(new MeshHelperProtocolError({}));
                  }
                };

                socket.setTimeout(STATUS_STREAM_HANDSHAKE_TIMEOUT_MS);
                socket.once("timeout", () => finishWithError(new MeshHelperUnavailableError({})));
                socket.once("connect", () =>
                  socket.write(`${JSON.stringify({ op: "status_stream" })}\n`),
                );
                socket.on("data", onData);
                socket.once("error", (cause) =>
                  finishWithError(new MeshHelperUnavailableError({ cause })),
                );
                socket.once("end", () => finishWithError(new MeshHelperUnavailableError({})));
                socket.once("close", () => finishWithError(new MeshHelperUnavailableError({})));
                return {
                  close: () => {
                    settled = true;
                    socket.setTimeout(0);
                    socket.destroy();
                  },
                };
              }),
              ({ close }) => Effect.sync(close),
            );
          }),
        { bufferSize: 1, strategy: "sliding" },
      ),
    forwardOpen: Effect.fn("MeshControl.forwardOpen")(function* (instanceId) {
      const { value } = yield* call({ op: "forward_open", instance_id: instanceId }, false).pipe(
        Effect.catchTags({
          MeshHelperRejectedError: (error) =>
            isUnknownControlOperation(error)
              ? Effect.fail(
                  new MeshHelperRejectedError({
                    detail:
                      "The running Noli Mesh helper is out of date and does not support loopback forwarding. Restart or update Noli and try again.",
                  }),
                )
              : Effect.fail(error),
        }),
      );
      const reply = yield* decodeForward(value).pipe(
        Effect.mapError((cause) => new MeshHelperProtocolError({ cause })),
      );
      if (reply.instance_id !== instanceId) {
        return yield* new MeshHelperProtocolError({});
      }
      return reply.port;
    }),
    forwardClose: Effect.fn("MeshControl.forwardClose")(function* (instanceId) {
      yield* call({ op: "forward_close", instance_id: instanceId }, false);
    }),
    forwardList: Effect.gen(function* () {
      const { value } = yield* call({ op: "forward_list" }, false);
      return yield* decodeForwardList(value).pipe(
        Effect.mapError((cause) => new MeshHelperProtocolError({ cause })),
      );
    }).pipe(Effect.withSpan("MeshControl.forwardList")),
    contextRequest: Effect.fn("MeshControl.contextRequest")(function* (instanceId, payload) {
      const { value } = yield* call(
        { op: "context_request", instance_id: instanceId, payload },
        false,
      ).pipe(
        Effect.catchTags({
          MeshHelperRejectedError: (error) =>
            Effect.fail(
              error.detail === HELPER_CONTEXT_DENIED_TEXT ? new MeshHelperDeniedError({}) : error,
            ),
        }),
      );
      return value;
    }),
    containerCapabilities: Effect.fn("MeshControl.containerCapabilities")(function* () {
      return yield* probeContainerCapabilities();
    }),
    openContainerPolicy: Effect.fn("MeshControl.openContainerPolicy")(function* () {
      yield* requireHelperIpc10();
      const { value, socket, handoffState } = yield* call({ op: "container_policy" }, true);
      const handshake = yield* decodePolicyHandshake(value).pipe(
        Effect.mapError((cause) => new MeshHelperProtocolError({ cause })),
        Effect.tapError(() =>
          Effect.sync(() => {
            handoffState?.detach();
            socket.destroy();
          }),
        ),
      );
      const policyEpoch = handshake.policy_epoch;
      const eventQueue = yield* Queue.bounded<
        ContainerPolicyGrantStateEvent,
        MeshControlError | Cause.Done
      >(POLICY_EVENT_BUFFER_SIZE);
      const closedDeferred = yield* Deferred.make<void>();
      const writeLock = Semaphore.makeUnsafe(1);

      let nextSeq = 1;
      let closed = false;
      let received: Buffer<ArrayBufferLike> = Buffer.alloc(0);
      let pendingReply: {
        readonly resolve: (value: unknown) => void;
        readonly reject: (error: MeshControlError) => void;
      } | null = null;

      const terminate = (error: MeshControlError) => {
        if (closed) return;
        closed = true;
        if (error._tag === "MeshHelperUnavailableError") resetObservedIpc();
        socket.destroy();
        const waiter = pendingReply;
        pendingReply = null;
        waiter?.reject(error);
        Queue.failCauseUnsafe(eventQueue, Cause.fail(error));
        Deferred.doneUnsafe(closedDeferred, Exit.void);
      };

      const onLine = (line: string) => {
        if (closed) return;
        const trimmed = line.trim();
        if (trimmed.length === 0) return;

        const maybeEvent = decodeGrantStateEventExit(trimmed);
        if (Exit.isSuccess(maybeEvent)) {
          if (maybeEvent.value.policy_epoch !== policyEpoch) {
            terminate(new MeshHelperProtocolError({}));
            return;
          }
          if (!Queue.offerUnsafe(eventQueue, maybeEvent.value)) {
            // Bounded event queue overflow: fence/close policy session cleanly (Mesh Addendum #4).
            terminate(
              new MeshHelperRejectedError({
                detail: "container_policy grant_state queue overflowed",
              }),
            );
          }
          return;
        }

        const envelope = decodeControlResponseExit(trimmed);
        if (Exit.isFailure(envelope)) {
          terminate(new MeshHelperProtocolError({ cause: envelope.cause }));
          return;
        }
        const waiter = pendingReply;
        pendingReply = null;
        if (waiter === null) {
          terminate(new MeshHelperProtocolError({}));
          return;
        }
        if (!envelope.value.ok) {
          waiter.reject(helperRefusal(envelope.value.error));
          return;
        }
        waiter.resolve(envelope.value.value);
      };

      const onData = (chunk: Buffer) => {
        if (closed) return;
        received = received.length === 0 ? Buffer.from(chunk) : Buffer.concat([received, chunk]);
        let offset = 0;
        while (!closed) {
          const newline = received.indexOf(0x0a, offset);
          if (newline < 0) break;
          if (newline - offset > MAX_MESSAGE_BYTES) {
            terminate(new MeshHelperProtocolError({}));
            return;
          }
          const line = received.subarray(offset, newline).toString("utf8");
          offset = newline + 1;
          onLine(line);
        }
        if (closed) return;
        if (offset >= received.length) {
          received = Buffer.alloc(0);
          return;
        }
        if (offset > 0) {
          received = Buffer.from(received.subarray(offset));
        }
        if (received.length > MAX_MESSAGE_BYTES) {
          terminate(new MeshHelperProtocolError({}));
        }
      };

      const closeSession = Effect.sync(() => {
        if (closed) return;
        closed = true;
        socket.destroy();
        const waiter = pendingReply;
        pendingReply = null;
        waiter?.reject(new MeshHelperUnavailableError({}));
        Queue.endUnsafe(eventQueue);
        Deferred.doneUnsafe(closedDeferred, Exit.void);
      });

      socket.on("data", onData);
      socket.once("error", (cause) => terminate(new MeshHelperUnavailableError({ cause })));
      socket.once("end", () => terminate(new MeshHelperUnavailableError({})));
      socket.once("close", () => terminate(new MeshHelperUnavailableError({})));
      handoffState?.detach();
      if (handoffState?.closed === true || socket.destroyed || !socket.readable) {
        terminate(
          new MeshHelperUnavailableError(
            handoffState?.error === undefined ? {} : { cause: handoffState.error },
          ),
        );
      } else {
        socket.resume();
      }

      yield* Effect.addFinalizer(() => closeSession);

      const sendMutation = Effect.fn("MeshControl.policyMutation")(function* (
        payload: Record<string, unknown>,
      ) {
        return yield* writeLock.withPermits(1)(
          Effect.gen(function* () {
            if (closed) {
              return yield* new MeshHelperUnavailableError({});
            }
            const seq = nextSeq++;
            const encodedMutation = yield* encodeJsonUnknown({ ...payload, seq }).pipe(
              Effect.mapError((cause) => new MeshHelperProtocolError({ cause })),
            );
            const raw = yield* Effect.callback<unknown, MeshControlError>((resume) => {
              if (closed) {
                resume(Effect.fail(new MeshHelperUnavailableError({})));
                return;
              }
              pendingReply = {
                resolve: (val) => resume(Effect.succeed(val)),
                reject: (err) => resume(Effect.fail(err)),
              };
              socket.write(`${encodedMutation}\n`, (err) => {
                if (err) {
                  terminate(new MeshHelperUnavailableError({ cause: err }));
                }
              });
              return Effect.sync(() => {
                if (pendingReply !== null) {
                  terminate(new MeshHelperUnavailableError({}));
                }
              });
            }).pipe(
              Effect.timeoutOrElse({
                duration: CONTROL_TIMEOUT,
                orElse: () => {
                  terminate(new MeshHelperUnavailableError({}));
                  return Effect.fail(new MeshHelperUnavailableError({}));
                },
              }),
            );
            const decoded = yield* decodePolicyMutationResult(raw).pipe(
              Effect.mapError((cause) => new MeshHelperProtocolError({ cause })),
            );
            if (decoded.seq !== undefined && decoded.seq !== seq) {
              terminate(new MeshHelperProtocolError({}));
              return yield* new MeshHelperProtocolError({});
            }
            return decoded;
          }),
        );
      });

      const brokerState: ContainerPolicySession["brokerState"] = (input) =>
        sendMutation({
          op: "broker_state",
          ready: input.ready,
          mesh_broker_api: input.meshBrokerApi,
          c2c: input.c2c,
          container_ssh: input.containerSsh,
        });

      const c2cRegister: ContainerPolicySession["c2cRegister"] = Effect.fn(
        "MeshControl.policy.c2cRegister",
      )(function* (input) {
        if (!C2C_GRANT_ID_RE.test(input.grant.grantId)) {
          return yield* new MeshHelperRejectedError({
            detail: "C2C grant_id must be 64 lowercase hexadecimal characters.",
          });
        }
        const srcErr = validateContainerThreadId(input.grant.sourceThreadId);
        if (srcErr !== null) return yield* new MeshHelperRejectedError({ detail: srcErr });
        const dstErr = validateContainerThreadId(input.grant.targetThreadId);
        if (dstErr !== null) return yield* new MeshHelperRejectedError({ detail: dstErr });
        const portErr = validateContainerPort(input.grant.targetPort);
        if (portErr !== null) return yield* new MeshHelperRejectedError({ detail: portErr });
        const nowMs = yield* Clock.currentTimeMillis;
        const leaseErr = validateContainerLease(input.grant.expiresAtMs, nowMs);
        if (leaseErr !== null) return yield* new MeshHelperRejectedError({ detail: leaseErr });
        if (input.direction === "outbound" && input.sourceGeneration === undefined) {
          return yield* new MeshHelperRejectedError({
            detail: "Outbound C2C registration requires source_generation.",
          });
        }
        if (input.direction === "inbound" && input.targetGeneration === undefined) {
          return yield* new MeshHelperRejectedError({
            detail: "Inbound C2C registration requires target_generation.",
          });
        }
        return yield* sendMutation({
          op: "c2c_register",
          direction: input.direction,
          target_peer_id: input.targetPeerId,
          ...(input.direction === "outbound" && input.sourceGeneration !== undefined
            ? { source_generation: input.sourceGeneration }
            : {}),
          ...(input.direction === "inbound" && input.targetGeneration !== undefined
            ? { target_generation: input.targetGeneration }
            : {}),
          grant: {
            grant_id: input.grant.grantId,
            source_peer_id: input.grant.sourcePeerId,
            source_thread_id: input.grant.sourceThreadId,
            target_thread_id: input.grant.targetThreadId,
            target_port: input.grant.targetPort,
            expires_at: input.grant.expiresAtMs,
          },
        });
      });

      const editorRegister: ContainerPolicySession["editorRegister"] = Effect.fn(
        "MeshControl.policy.editorRegister",
      )(function* (input) {
        if (input.grantId.trim().length === 0) {
          return yield* new MeshHelperRejectedError({ detail: "Editor grant_id is required." });
        }
        const threadErr = validateContainerThreadId(input.targetThreadId);
        if (threadErr !== null) return yield* new MeshHelperRejectedError({ detail: threadErr });
        if (!CONTAINER_THREAD_SLUG_RE.test(input.targetSlug)) {
          return yield* new MeshHelperRejectedError({
            detail: "Editor target_slug must be 24 lowercase hexadecimal characters.",
          });
        }
        if (input.targetSlug !== deriveContainerThreadSlug(input.targetThreadId)) {
          return yield* new MeshHelperRejectedError({
            detail: "Editor target_slug does not match sha256(target_thread_id)[:24].",
          });
        }
        const nowMs = yield* Clock.currentTimeMillis;
        const leaseErr = validateContainerLease(input.expiresAtMs, nowMs);
        if (leaseErr !== null) return yield* new MeshHelperRejectedError({ detail: leaseErr });
        if (input.direction === "local" && input.sourcePeerId !== input.targetPeerId) {
          return yield* new MeshHelperRejectedError({
            detail: "Local editor registration requires source_peer_id === target_peer_id.",
          });
        }
        if (
          (input.direction === "inbound" || input.direction === "local") &&
          input.targetGeneration === undefined
        ) {
          return yield* new MeshHelperRejectedError({
            detail: "Inbound and local editor registrations require target_generation.",
          });
        }
        return yield* sendMutation({
          op: "editor_register",
          grant_id: input.grantId,
          direction: input.direction,
          source_peer_id: input.sourcePeerId,
          target_peer_id: input.targetPeerId,
          target_thread_id: input.targetThreadId,
          target_slug: input.targetSlug,
          ...(input.direction !== "outbound" && input.targetGeneration !== undefined
            ? { target_generation: input.targetGeneration }
            : {}),
          expires_at: input.expiresAtMs,
        });
      });

      const grantRenew: ContainerPolicySession["grantRenew"] = Effect.fn(
        "MeshControl.policy.grantRenew",
      )(function* (input) {
        if (input.grantId.trim().length === 0) {
          return yield* new MeshHelperRejectedError({ detail: "grant_id is required." });
        }
        const nowMs = yield* Clock.currentTimeMillis;
        const leaseErr = validateContainerLease(input.expiresAtMs, nowMs);
        if (leaseErr !== null) return yield* new MeshHelperRejectedError({ detail: leaseErr });
        return yield* sendMutation({
          op: "grant_renew",
          grant_id: input.grantId,
          expires_at: input.expiresAtMs,
        });
      });

      const grantRevoke: ContainerPolicySession["grantRevoke"] = Effect.fn(
        "MeshControl.policy.grantRevoke",
      )(function* (input) {
        if (input.grantId.trim().length === 0) {
          return yield* new MeshHelperRejectedError({ detail: "grant_id is required." });
        }
        return yield* sendMutation({
          op: "grant_revoke",
          grant_id: input.grantId,
        });
      });

      const attachmentInvalidate: ContainerPolicySession["attachmentInvalidate"] = Effect.fn(
        "MeshControl.policy.attachmentInvalidate",
      )(function* (input) {
        const threadErr = validateContainerThreadId(input.threadId);
        if (threadErr !== null) return yield* new MeshHelperRejectedError({ detail: threadErr });
        return yield* sendMutation({
          op: "attachment_invalidate",
          thread_id: input.threadId,
          generation: input.generation,
        });
      });

      return {
        policyEpoch,
        events: Stream.fromQueue(eventQueue),
        closed: Deferred.await(closedDeferred),
        close: closeSession,
        brokerState,
        c2cRegister,
        editorRegister,
        grantRenew,
        grantRevoke,
        attachmentInvalidate,
      } satisfies ContainerPolicySession;
    }),
    c2cRegister: Effect.fn("MeshControl.c2cRegister")((session, input) =>
      session.c2cRegister(input),
    ),
    editorRegister: Effect.fn("MeshControl.editorRegister")((session, input) =>
      session.editorRegister(input),
    ),
    grantRenew: Effect.fn("MeshControl.grantRenew")((session, input) => session.grantRenew(input)),
    grantRevoke: Effect.fn("MeshControl.grantRevoke")((session, input) =>
      session.grantRevoke(input),
    ),
    brokerState: Effect.fn("MeshControl.brokerState")((session, input) =>
      session.brokerState(input),
    ),
    attachmentInvalidate: Effect.fn("MeshControl.attachmentInvalidate")((session, input) =>
      session.attachmentInvalidate(input),
    ),
    sshContainerDial: Effect.fn("MeshControl.sshContainerDial")(function* (input) {
      if (!CONTAINER_THREAD_SLUG_RE.test(input.threadSlug)) {
        return yield* new MeshHelperRejectedError({
          detail:
            "Container SSH selector must be a 24-character lowercase hexadecimal thread slug.",
        });
      }
      yield* requireHelperIpc10();
      const { value, socket, handoffState } = yield* call(
        {
          op: "ssh_container_dial",
          instance_id: input.instanceId,
          payload: { target_slug: input.threadSlug },
        },
        true,
      );
      const ack = yield* decodeSshContainerDialAck(value).pipe(
        Effect.mapError((cause) => new MeshHelperProtocolError({ cause })),
        Effect.tapError(() =>
          Effect.sync(() => {
            handoffState?.detach();
            socket.destroy();
          }),
        ),
      );
      handoffState?.detach();
      if (
        ack.instance_id !== input.instanceId ||
        ack.target_slug !== input.threadSlug ||
        ack.container_ssh_api !== MESH_CONTAINER_SSH_API_VERSION
      ) {
        socket.destroy();
        return yield* new MeshHelperProtocolError({});
      }
      return {
        socket,
        targetSlug: ack.target_slug,
        instanceId: ack.instance_id,
        containerSshApi: ack.container_ssh_api,
      } satisfies SshContainerDialResult;
    }),
    sshInfoSelf: Effect.fn("MeshControl.sshInfoSelf")(function* (selfInstanceId) {
      yield* requireHelperIpc10();
      const instanceId =
        selfInstanceId !== undefined && selfInstanceId.length > 0
          ? selfInstanceId
          : (yield* statusAfter({ op: "status" })).instance_id;
      const { value } = yield* call({ op: "ssh_info", instance_id: instanceId }, false);
      const hostKey = (yield* decodeSshInfo(value).pipe(
        Effect.mapError((cause) => new MeshHelperProtocolError({ cause })),
      )).host_key;
      return { instanceId, hostKey };
    }),
  });
});

export const layer = Layer.effect(MeshControl, make);

/**
 * Approves an incoming pairing. Fleet sync is granted only to a requester this machine finds on
 * the tailnet, which makes it a server: a phone never listens, so it is never found. One not
 * found yet is looked for first, so nobody has to run discovery before approving.
 */
export const approvePairing = Effect.fn("MeshControl.approvePairing")(function* (
  control: MeshControl["Service"],
  requestId: string,
  role: MeshControllerRole = "control",
) {
  if (role === "control_fleet_sync") {
    const offered = (status: HelperStatus) => {
      const pairing = status.pairings.find((entry) => entry.request_id === requestId);
      return (
        pairing !== undefined &&
        meshOffersFleetSync(
          { peers: status.peers.map((peer) => ({ instanceId: peer.instance_id })) },
          { direction: pairing.direction, instanceId: pairing.instance_id },
        )
      );
    };
    if (
      !offered(yield* control.status) &&
      !offered(yield* control.statusAfter({ op: "discover" }))
    ) {
      return yield* new MeshHelperRejectedError({
        detail:
          "Fleet sync is only for a server this machine discovered. On LAN, open its pairing window or pair both directions first, or approve without fleet sync.",
      });
    }
  }
  return yield* control.request({ op: "pair_approve", request_id: requestId, role });
});

const helperPeers = (status: HelperStatus) => ({
  peers: status.peers.map((peer) => ({ instanceId: peer.instance_id })),
});

/**
 * Changes what a paired device may do here, without pairing again. Fleet sync follows the same
 * rule as approval. Answers whether the role changed; the helper then closed the device's
 * connections, and each new one names the new role.
 */
export const setControllerRole = Effect.fn("MeshControl.setControllerRole")(function* (
  control: MeshControl["Service"],
  controllerId: string,
  role: MeshControllerRole,
) {
  const status = yield* control.status;
  const grant = status.controllers.find((entry) => entry.controller_id === controllerId);
  if (grant === undefined) {
    return yield* new MeshHelperRejectedError({
      detail: "That device is no longer paired with this machine.",
    });
  }
  if (grant.role === role) return false;
  if (
    role === "control_fleet_sync" &&
    !meshControllerOffersFleetSync(helperPeers(status), controllerId) &&
    !meshControllerOffersFleetSync(
      helperPeers(yield* control.statusAfter({ op: "discover" })),
      controllerId,
    )
  ) {
    return yield* new MeshHelperRejectedError({
      detail: "Sharing is only for a server this machine discovered.",
    });
  }
  yield* control.request({ op: "set_role", controller_id: controllerId, role });
  return true;
});

/** Whether this server granted the controller `control_fleet_sync`; not while the helper is silent. */
export const fleetSyncGranted = (controllerId: string) =>
  Effect.flatMap(MeshControl, (control) => control.status).pipe(
    Effect.map((status) =>
      status.controllers.some(
        (grant) => grant.controller_id === controllerId && grant.role === "control_fleet_sync",
      ),
    ),
    Effect.orElseSucceed(() => false),
  );
