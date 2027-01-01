import * as Schema from "effect/Schema";
import { GuestMessageId, GuestShareId, ThreadId, TurnItemId } from "./baseSchemas.ts";
import type { OrchestrationV2AppThreadLineage } from "./orchestrationV2.ts";

export function canShareThreadLineage(
  lineage: Pick<OrchestrationV2AppThreadLineage, "relationshipToParent" | "sideChat">,
) {
  return lineage.relationshipToParent !== "subagent" && lineage.sideChat !== true;
}

export const FriendName = Schema.String.check(
  Schema.isPattern(/^[^\p{Cc}\p{Cf}\p{Zl}\p{Zp}]{1,40}$/u),
  Schema.makeFilter((value) => value.trim() === value && value.length > 0),
);
const RESERVED_FRIEND_DOMAINS = new Set([
  "localhost",
  "local",
  "internal",
  "lan",
  "localdomain",
  "corp",
  "home",
  "intranet",
  "invalid",
  "test",
  "example",
]);
const DNS_LABEL_RE = /^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/;
const PUBLIC_TLD_RE = /^(?:[a-z]{2,63}|xn--[a-z0-9](?:[a-z0-9-]{0,57}[a-z0-9])?)$/;
const LEGACY_TAILSCALE_FRIEND_ADDRESS_RE =
  /^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.[a-z0-9-]{1,63}\.ts\.net$/;

export function isLegacyTailscaleFriendAddress(address: string): boolean {
  return LEGACY_TAILSCALE_FRIEND_ADDRESS_RE.test(address);
}

export function isValidFriendAddress(value: string): boolean {
  if (value.length === 0 || value.length > 253 || value.endsWith(".")) return false;
  const labels = value.split(".");
  if (labels.length < 2) return false;
  for (const label of labels) {
    if (!DNS_LABEL_RE.test(label)) return false;
  }
  const tld = labels[labels.length - 1]!;
  if (!PUBLIC_TLD_RE.test(tld) || RESERVED_FRIEND_DOMAINS.has(tld)) return false;
  if (value === "home.arpa" || value.endsWith(".home.arpa")) return false;
  return true;
}

export const FriendAddress = Schema.String.check(
  Schema.isMaxLength(253),
  Schema.makeFilter(isValidFriendAddress),
);
export const FriendEntranceProvider = Schema.Literals(["tailscale_funnel", "cloudflared"]);
export type FriendEntranceProvider = typeof FriendEntranceProvider.Type;
export const FriendLoopbackPort = Schema.Int.check(
  Schema.isGreaterThanOrEqualTo(1024),
  Schema.isLessThanOrEqualTo(65535),
);
export const FriendEntranceProtocol = Schema.Literals(["quic", "http2"]);
export type FriendEntranceProtocol = typeof FriendEntranceProtocol.Type;
export const FriendProbeIssue = Schema.Literals([
  "dns",
  "origin_mismatch",
  "edge_blocked",
  "tls",
  "wrong_target",
]);
export type FriendProbeIssue = typeof FriendProbeIssue.Type;
export const FriendPublicName = Schema.String.check(
  Schema.isPattern(/^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/),
);
export const FriendSecret = Schema.String.check(Schema.isPattern(/^[a-f0-9]{32}$/));
export const FriendCredential = Schema.String.check(Schema.isPattern(/^[a-f0-9]{64}$/));
const uuid = Schema.String.check(Schema.isUUID());
export const FriendInvite = Schema.Struct({
  address: FriendAddress,
  secret: FriendSecret,
  name: FriendName,
  title: Schema.String.check(Schema.isMaxLength(256)),
});
export type FriendInvite = typeof FriendInvite.Type;
const isInvite = Schema.is(FriendInvite);
export function parseFriendInvite(raw: string): FriendInvite | null {
  if (raw.length > 4096) return null;
  try {
    const url = new URL(raw);
    if (
      url.username ||
      url.password ||
      url.port ||
      url.search ||
      (url.pathname !== "/join" && url.pathname !== "")
    )
      return null;
    const params = new URLSearchParams(url.hash.slice(1));
    const address =
      url.protocol === "https:" && url.pathname === "/join"
        ? url.hostname
        : (url.protocol === "noli:" || url.protocol === "noli-canary:") &&
            url.hostname === "join" &&
            url.pathname === ""
          ? params.get("address")
          : null;
    const value = {
      address,
      secret: params.get("secret"),
      name: params.get("name"),
      title: params.get("title"),
    };
    return isInvite(value) ? value : null;
  } catch {
    return null;
  }
}
export function friendInviteUrl({ address, ...params }: FriendInvite) {
  return "https://" + address + "/join#" + new URLSearchParams(params).toString();
}
export const FriendEntrance = Schema.Struct({
  state: Schema.Literals([
    "off",
    "stopping",
    "cleanup_failed",
    "needs_login",
    "needs_approval",
    "not_allowed",
    "unsupported",
    "starting",
    "on",
    "certificate_error",
    "tool_missing",
    "tool_damaged",
    "auth_error",
    "bind_error",
    "unavailable",
  ]),
  provider: Schema.optionalKey(FriendEntranceProvider),
  public_name: Schema.optionalKey(Schema.String),
  hostname: Schema.optionalKey(FriendAddress),
  loopbackPort: Schema.optionalKey(FriendLoopbackPort),
  hasToken: Schema.optionalKey(Schema.Boolean),
  protocol: Schema.optionalKey(FriendEntranceProtocol),
  address: Schema.optionalKey(FriendAddress),
  approval_url: Schema.optionalKey(Schema.String),
  previousAddress: Schema.optionalKey(FriendAddress),
  check: Schema.optionalKey(Schema.Literals(["pending", "reachable", "unverified"])),
  probeIssue: Schema.optionalKey(FriendProbeIssue),
});
export type FriendEntrance = typeof FriendEntrance.Type;
const share = { shareId: GuestShareId };
const remote = { ...share, address: FriendAddress };
export const FriendThreadInput = Schema.Struct(remote);
export const FriendHistoryInput = Schema.Struct({
  ...remote,
  cursor: Schema.String.check(Schema.isMaxLength(4096)),
});
export const FriendItemInput = Schema.Struct({ ...remote, itemId: TurnItemId });
export const FriendAssetRequest = Schema.Struct({
  itemId: TurnItemId,
  kind: Schema.Literals(["attachment", "tool", "visual", "viewed", "reply"]),
  source: Schema.String.check(Schema.isMaxLength(4096)),
});
export const FriendAssetInput = Schema.Struct({ ...remote, ...FriendAssetRequest.fields });
export const FriendAssetChunk = Schema.Struct({
  mimeType: Schema.String.check(Schema.isMaxLength(100)),
  data: Schema.String.check(Schema.isMaxLength(90000)),
});
const version = Schema.String.check(Schema.isMaxLength(100));
export const FriendDelivery = Schema.Struct({
  ...share,
  id: Schema.String,
  text: Schema.String,
  title: Schema.String,
  status: Schema.Literals(["pending", "failed", "waiting", "unsent"]),
  files: Schema.Array(Schema.String),
});
export type FriendDelivery = typeof FriendDelivery.Type;
const listedThreads = Schema.Array(
  Schema.Struct({
    ...share,
    title: Schema.String,
    updatedAt: Schema.String,
    unavailable: Schema.optionalKey(Schema.Boolean),
    answers: Schema.optionalKey(
      Schema.Array(
        Schema.Struct({
          id: Schema.String,
          status: Schema.Literals(["pending", "sent", "dismissed"]),
        }),
      ),
    ),
  }),
);
export const FriendListing = Schema.Struct({
  version: Schema.optionalKey(version),
  name: FriendName,
  threads: listedThreads,
  forwarded: Schema.optionalKey(listedThreads),
});
export type FriendListing = typeof FriendListing.Type;
const machine = { machine: FriendCredential, label: Schema.String.check(Schema.isMaxLength(128)) };
const target = {
  gateway: FriendCredential,
  tailnet: Schema.String.check(Schema.isMaxLength(255)),
  machine: FriendCredential,
};
const offer = { ...target, id: uuid, threadId: ThreadId, friendId: uuid };
const remoteShares = Schema.Array(
  Schema.Struct({
    ...machine,
    ...share,
    friendId: uuid,
    gateway: Schema.optionalKey(FriendCredential),
    title: Schema.String,
    waiting: Schema.optionalKey(Schema.Number),
    waitingStale: Schema.optionalKey(Schema.Boolean),
    status: Schema.Literals(["checking", "ready", "away", "update", "attention", "failed"]),
  }),
);
const machineAccess = {
  disabled: Schema.Array(Schema.Struct({ ...machine, friendId: uuid })),
  remote: remoteShares,
};
export const FriendsState = Schema.Struct({
  offlineAccess: Schema.optionalKey(Schema.Struct(machineAccess)),
  waiting: Schema.optionalKey(Schema.Struct({ count: Schema.Number, uncertain: Schema.Boolean })),
  hosted: Schema.optionalKey(Schema.Number),
  mesh: Schema.optionalKey(
    Schema.Struct({
      key: FriendCredential,
      tailnet: Schema.String,
      online: Schema.Boolean,
      tailscaleOnline: Schema.optionalKey(Schema.Boolean),
      hosted: Schema.Number,
      ...machineAccess,
    }),
  ),
  allowed: Schema.Boolean,
  manage: Schema.Boolean,
  canConfigureLocalIngress: Schema.optionalKey(Schema.Boolean),
  join: Schema.Boolean,
  enabled: Schema.Boolean,
  entrance: FriendEntrance,
  name: Schema.String,
  connected: Schema.Number,
  friends: Schema.Array(
    Schema.Struct({
      id: Schema.String,
      name: Schema.NullOr(Schema.String),
      invitedBy: Schema.NullOr(Schema.String),
      unpaired: Schema.optionalKey(Schema.Boolean),
      joinedAt: Schema.NullOr(Schema.Number),
      expiresAt: Schema.Number,
      seen: Schema.Boolean,
    }),
  ),
  shares: Schema.Array(
    Schema.Struct({
      ...share,
      threadId: ThreadId,
      title: Schema.String,
      friendId: Schema.String,
      gateway: Schema.optionalKey(FriendCredential),
      waiting: Schema.Number,
      updatedAt: Schema.String,
    }),
  ),
  connections: Schema.Array(
    Schema.Struct({
      address: FriendAddress,
      name: FriendName,
      status: Schema.Literals(["joining", "online", "offline", "removed", "used", "known"]),
      threads: FriendListing.fields.threads,
      version: Schema.optionalKey(version),
      localVersion: Schema.optionalKey(version),
      deliveries: Schema.optionalKey(Schema.Array(FriendDelivery)),
      opened: Schema.Array(GuestShareId),
    }),
  ),
});
export type FriendsState = typeof FriendsState.Type;

export function waitingSuggestions(
  shares: ReadonlyArray<{ waiting?: number; waitingStale?: boolean }>,
) {
  let count = 0;
  let uncertain = false;
  for (const share of shares) {
    count += share.waiting ?? 0;
    if (share.waiting === undefined || share.waitingStale) uncertain = true;
  }
  return { count, uncertain };
}

export const FriendSuggestion = Schema.Struct({
  id: uuid,
  text: Schema.String.check(Schema.isMaxLength(4000)),
  files: Schema.Array(
    Schema.Struct({
      name: Schema.String.check(Schema.isMaxLength(255)),
      mimeType: Schema.String.check(Schema.isMaxLength(256)),
      data: Schema.String.check(Schema.isMaxLength(14_000_000)),
    }),
  ).check(Schema.isMaxLength(4)),
});
export type FriendSuggestion = typeof FriendSuggestion.Type;
export const FriendsAction = Schema.Union([
  Schema.Struct({
    type: Schema.Literal("enable"),
    name: FriendName,
    provider: Schema.optionalKey(FriendEntranceProvider),
    publicName: Schema.optionalKey(FriendPublicName),
    customHostname: Schema.optionalKey(FriendAddress),
    loopbackPort: Schema.optionalKey(FriendLoopbackPort),
  }),
  Schema.Struct({ type: Schema.Literal("disable") }),
  Schema.Struct({
    type: Schema.Literal("setCloudflaredToken"),
    token: Schema.RedactedFromValue(Schema.String.check(Schema.isMaxLength(4096))),
  }),
  Schema.Struct({ type: Schema.Literal("clearCloudflaredToken") }),
  Schema.Struct({ type: Schema.Literal("clearCloudflaredOrphanRecord") }),
  Schema.Struct({
    type: Schema.Literal("reserve"),
    ...offer,
    ...machine,
    title: Schema.String.check(Schema.isMaxLength(200)),
    inviteHash: Schema.optionalKey(FriendCredential),
    issued: Schema.Int,
  }),
  Schema.Struct({
    type: Schema.Literal("host"),
    ...offer,
    name: Schema.optionalKey(FriendName),
    replaces: Schema.optionalKey(GuestShareId),
  }),
  Schema.Struct({
    type: Schema.Literal("confirm"),
    ...target,
    id: uuid,
    replaces: Schema.optionalKey(GuestShareId),
  }),
  Schema.Struct({
    type: Schema.Literal("cancel"),
    gateway: FriendCredential,
    id: uuid,
    inviteHash: Schema.optionalKey(FriendCredential),
  }),
  Schema.Struct({
    type: Schema.Literal("allowMachine"),
    ...machine,
    friendId: uuid,
    allowed: Schema.Boolean,
  }),
  Schema.Struct({ type: Schema.Literal("stopAll") }),
  Schema.Struct({
    type: Schema.Literal("share"),
    threadId: ThreadId,
    friendId: uuid,
    id: uuid,
    secret: Schema.optionalKey(FriendSecret),
    replaces: Schema.optionalKey(GuestShareId),
  }),
  Schema.Struct({ type: Schema.Literal("renew"), friendId: uuid, secret: FriendSecret }),
  Schema.Struct({ type: Schema.Literals(["remove", "seen"]), friendId: uuid }),
  Schema.Struct({ type: Schema.Literal("stop"), ...share, threadId: ThreadId }),
  Schema.Struct({
    type: Schema.Literals(["send", "dismiss"]),
    ...share,
    threadId: ThreadId,
    guestMessageId: GuestMessageId,
  }),
  Schema.Struct({ type: Schema.Literal("join"), invite: FriendInvite, name: FriendName }),
  Schema.Struct({ type: Schema.Literal("forget"), address: FriendAddress }),
  Schema.Struct({ type: Schema.Literals(["leave", "opened"]), ...remote }),
  Schema.Struct({
    type: Schema.Literals(["retry", "discard"]),
    ...remote,
    id: Schema.String.check(Schema.isMaxLength(64)),
  }),
  Schema.Struct({ type: Schema.Literal("suggest"), ...remote, suggestion: FriendSuggestion }),
]);
export type FriendsAction = typeof FriendsAction.Type;
export class FriendsError extends Schema.TaggedError<FriendsError>()("FriendsError", {
  reason: Schema.Literals([
    "update",
    "denied",
    "unavailable",
    "changed",
    "offline",
    "busy",
    "invalid",
    "used",
    "known",
    "removed",
  ]),
}) {}
