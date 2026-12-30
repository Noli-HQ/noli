import { useAssetUrlState } from "../../assets/assetUrls";
import type { EnvironmentId } from "@noli/contracts/baseSchemas";
import type { ChatAttachment } from "@noli/contracts/chatAttachment";
import type { ScopedThreadRef } from "@noli/contracts/environment";
import {
  FriendName,
  FriendPublicName,
  friendInviteUrl,
  waitingSuggestions,
  type FriendsState,
} from "@noli/contracts/friends";
import type { ThreadGuestShare } from "@noli/contracts/guestShare";
import { randomUUID } from "../../lib/utils";
import { Link } from "@tanstack/react-router";
import * as Schema from "effect/Schema";
import { T, useGT } from "gt-react";
import { useState } from "react";
import { UsersIcon, LinkIcon, ChevronDownIcon } from "lucide-react";
import { Menu, MenuTrigger, MenuPopup, MenuItem } from "../ui/menu";
import { requestConfirmDialog } from "../../confirmDialog";
import { offerShare } from "../../state/friendOffers";
import {
  openFriends,
  shareWithFriend,
  useFriendAction,
  useFriendHosts,
  useFriendsDialog,
} from "../../state/friends";
import { Button } from "../ui/button";
import { Input } from "../ui/input";
import { Switch } from "../ui/switch";
import { DialogTitle } from "../ui/dialog";
import { toastManager } from "../ui/toast";
import { SettingsPageContainer, SettingsRow, SettingsSection } from "../settings/settingsLayout";
import { useSettingsScope } from "../settings/SettingsScopeContext";

const validName = Schema.is(FriendName);
const validPublicName = Schema.is(FriendPublicName);
type Machine = { environmentId: EnvironmentId; state: FriendsState };
function newSecret() {
  return Array.from(crypto.getRandomValues(new Uint8Array(16)), (v) =>
    v.toString(16).padStart(2, "0"),
  ).join("");
}
function useCopyInvite(state: FriendsState) {
  const gt = useGT();
  const [fallback, setFallback] = useState("");
  const copy = async (secret: string, title: string) => {
    const address = state.entrance.address;
    if (!address) return;
    const url = friendInviteUrl({ address, name: state.name, title: title.slice(0, 256), secret });
    try {
      await navigator.clipboard.writeText(url);
      setFallback("");
      toastManager.add({ type: "success", title: gt`Invite copied. It expires in seven days.` });
      return true;
    } catch {
      setFallback(url);
      return false;
    }
  };
  return {
    copy,
    link: fallback ? (
      <Input
        aria-label={gt`Copy this invite`}
        readOnly
        value={fallback}
        onFocus={(e) => e.currentTarget.select()}
      />
    ) : null,
  };
}
function AddressCheck({ check }: { check: FriendsState["entrance"]["check"] }) {
  const gt = useGT();
  if (check === "reachable") return gt`Reachable`;
  return check === "pending"
    ? gt`Checking the public address. Friends may not be able to connect yet.`
    : gt`Noli couldn’t verify that friends can reach this address.`;
}

export function ShareThread({
  thread,
  title,
  state: sourceState,
}: {
  thread: ScopedThreadRef;
  title: string;
  state: FriendsState;
}) {
  const hosts = useFriendHosts();
  const source = hosts.find((h) => h.environmentId === thread.environmentId);
  const gateways = hosts.filter((h) => h.state?.enabled && h.state.mesh);
  const gateway = sourceState.enabled
    ? source
    : (gateways.find((h) => h.state?.mesh?.tailnet === sourceState.mesh?.tailnet) ?? gateways[0]);
  const state = gateway?.state ?? sourceState;
  const remote = gateway?.environmentId !== thread.environmentId;
  const { act, operate } = useFriendAction(thread.environmentId);
  const gt = useGT();
  const { copy, link } = useCopyInvite(state);
  const [busy, setBusy] = useState(false);
  const current = sourceState.shares.find((s) => s.threadId === thread.threadId);
  const recipient =
    state.friends.find((f) => f.id === current?.friendId)?.name ?? gt`your invited friend`;
  const share = async (friendId?: string) => {
    if (
      current &&
      !(await requestConfirmDialog(gt`Stop sharing with ${{ recipient }} and switch friends?`, {
        confirmLabel: gt`Switch friends`,
      }))
    )
      return;
    const dialog = useFriendsDialog.getState().surface;
    setBusy(true);
    const secret = friendId ? undefined : newSecret();
    const input = {
      threadId: thread.threadId,
      id: randomUUID(),
      friendId: friendId ?? randomUUID(),
      ...(current ? { replaces: current.shareId } : {}),
    };
    const name = state.friends.find((f) => f.id === friendId)?.name;
    const shared = remote
      ? !!source?.key &&
        !!gateway?.key &&
        !!state.mesh &&
        (await offerShare(
          thread.environmentId,
          gateway.environmentId,
          {
            type: "host",
            ...input,
            machine: source.key,
            gateway: gateway.key,
            tailnet: state.mesh.tailnet,
            ...(name ? { name } : {}),
          },
          source.label,
          title,
          secret,
          gt`The gateway’s Mesh key changed. Trust the new key and share this thread?`,
          gt`Couldn’t update sharing. Check your access and try again.`,
        ))
      : await act({ type: "share", ...input, ...(secret ? { secret } : {}) });
    if (shared) {
      const currentDialog = () => useFriendsDialog.getState().surface === dialog;
      const copied = secret && currentDialog() && (await copy(secret, title));
      if (!currentDialog()) {
        if (!copied)
          toastManager.add({
            type: "success",
            title: secret
              ? gt`Thread shared. Copy a new invite in Settings → Friends.`
              : gt`Thread shared.`,
          });
      } else if (!secret || copied) openFriends(null);
    }
    setBusy(false);
  };
  const problem =
    !sourceState.manage || !state.manage
      ? gt`You need full control of both machines.`
      : remote && (!sourceState.mesh?.online || !state.mesh?.online)
        ? gt`Turn on Mesh on both machines to share.`
        : remote && sourceState.mesh?.tailnet !== state.mesh?.tailnet
          ? gt`Both machines must be on the same tailnet.`
          : null;
  const disabled =
    !operate ||
    !!problem ||
    !state.manage ||
    state.entrance.state !== "on" ||
    busy ||
    !!current?.waiting;
  return (
    <>
      <DialogTitle>
        <T>Share with a friend</T>
      </DialogTitle>
      <div>
        <p className="line-clamp-2 text-sm font-medium wrap-anywhere" dir="auto">
          {title}
        </p>
        {gateway ? (
          <p className="mt-0.5 truncate text-xs text-secondary-label">{gt`Gateway · ${{ machine: gateway.label }}`}</p>
        ) : null}
      </div>
      {problem ? (
        <p role="alert" className="text-sm">
          {problem}
        </p>
      ) : null}
      <p className="text-sm text-muted-foreground">
        <T>
          Your friend sees the full history, live output and files, including sensitive content. You
          decide which suggestions to send to the agent.
        </T>
      </p>
      {current ? (
        <p>
          {current.waiting
            ? gt`Send or dismiss waiting suggestions before switching friends.`
            : gt`Shared with ${{ recipient }}`}
        </p>
      ) : null}
      {state.entrance.state !== "on" ? (
        <Link
          to="/settings/friends"
          search={{ machine: gateway?.environmentId ?? thread.environmentId }}
          onClick={() => openFriends(null)}
        >
          <T>Check sharing in Settings</T>
        </Link>
      ) : state.entrance.check !== "reachable" ? (
        <p role="status" className="text-sm">
          <AddressCheck check={state.entrance.check} />
        </p>
      ) : null}
      <div className="grid gap-1 empty:hidden">
        {state.friends.map((f) =>
          f.name && f.id !== current?.friendId ? (
            <Button
              variant="ghost"
              key={f.id}
              disabled={
                disabled ||
                !!state.mesh?.disabled.some((r) => r.machine === source?.key && r.friendId === f.id)
              }
              onClick={() => share(f.id)}
            >
              <UsersIcon />
              <span className="me-auto truncate">{f.name}</span>
              {state.mesh?.disabled.some(
                (r) => r.machine === source?.key && r.friendId === f.id,
              ) ? (
                gt` · Blocked on this machine`
              ) : (
                <span className="text-xs text-secondary-label">
                  <T>Share</T>
                </span>
              )}
            </Button>
          ) : null,
        )}
      </div>
      <div className="grid gap-1.5">
        <Button disabled={disabled} onClick={() => share()}>
          <LinkIcon />
          <T>Copy invite link</T>
        </Button>
        <p className="text-xs text-secondary-label">
          <T>The first person to use the link can join. It expires in seven days.</T>
        </p>
      </div>
      {busy && remote ? (
        <p role="status" className="text-sm">
          <T>Checking the connection to the thread…</T>
        </p>
      ) : null}
      {link}
    </>
  );
}
function useStopSharing(environmentId: EnvironmentId) {
  const gt = useGT();
  const { act } = useFriendAction(environmentId);
  return async (
    threadId: ScopedThreadRef["threadId"],
    shareId: ThreadGuestShare["id"],
    waiting: number,
  ) => {
    if (
      waiting &&
      !(await requestConfirmDialog(
        gt`Stop sharing and discard waiting suggestions?` +
          "\n" +
          gt`Waiting suggestions to discard · ${{ waiting }}`,
        {
          confirmLabel: gt`Stop sharing`,
        },
      ))
    )
      return;
    await act({ type: "stop", threadId, shareId });
  };
}
function PendingFile({
  file,
  environmentId,
}: {
  file: ChatAttachment;
  environmentId: EnvironmentId;
}) {
  const asset = useAssetUrlState(environmentId, {
    _tag: "attachment",
    attachmentId: file.id,
    fileName: file.name,
    mimeType: file.mimeType,
    disposition: "attachment",
  });
  const label = (
    <>
      {displaySuggestion(file.name)} · {file.sizeBytes.toLocaleString()} <T>bytes</T>
    </>
  );
  return asset._tag === "Success" ? (
    <a className="block truncate text-xs underline" href={asset.url} download={file.name}>
      {label}
    </a>
  ) : (
    <p className="truncate text-xs">{label}</p>
  );
}
function displaySuggestion(text: string) {
  return text.replace(/[\p{Cc}\p{Cf}\p{Default_Ignorable_Code_Point}\p{Zl}\p{Zp}]/gu, (c) =>
    c === "\n" || c === "\t"
      ? c
      : "⟦U+" + c.codePointAt(0)!.toString(16).toUpperCase().padStart(4, "0") + "⟧",
  );
}

type SharedThreadProps = { thread: ScopedThreadRef; share: ThreadGuestShare };

function useRecipient({ thread, share }: SharedThreadProps) {
  const gt = useGT();
  const host = useFriendHosts().find((h) =>
    share.host === "self" ? h.environmentId === thread.environmentId : h.key === share.host,
  );
  return (
    share.guestName ??
    host?.state?.friends.find((f) => f.id === share.friendId)?.name ??
    gt`Invited friend`
  );
}
export function ShareControl({
  thread,
  share,
  title,
  jumpToReview,
}: SharedThreadProps & { title: string; jumpToReview: () => void }) {
  const name = useRecipient({ thread, share });
  const gt = useGT();
  const stop = useStopSharing(thread.environmentId);
  const { operate } = useFriendAction(thread.environmentId);
  const waiting = share.messages.filter((m) => m.status === "pending").length;
  const label = gt`Shared with ${{ name }}`;
  return (
    <div className="shrink-0 [-webkit-app-region:no-drag]">
      <Menu>
        <MenuTrigger
          render={<Button variant="ghost" size="sm" aria-label={label} disabled={!operate} />}
        >
          <UsersIcon />
          <span className="hidden max-w-36 truncate sm:inline">{name}</span>
          <ChevronDownIcon className="hidden sm:block" />
        </MenuTrigger>
        <MenuPopup align="end">
          <p className="max-w-64 truncate px-2 py-1.5 text-xs text-secondary-label">{label}</p>
          {waiting > 0 ? (
            <MenuItem onClick={jumpToReview}>
              <T>Jump to suggestions</T>
            </MenuItem>
          ) : null}
          <MenuItem onClick={() => shareWithFriend(thread, title)}>
            <T>Switch friends</T>
          </MenuItem>
          <MenuItem onClick={() => stop(thread.threadId, share.id, waiting)}>
            <T>Stop sharing</T>
          </MenuItem>
        </MenuPopup>
      </Menu>
    </div>
  );
}

export function FriendReview({
  thread,
  share,
  mode,
}: {
  thread: ScopedThreadRef;
  share: ThreadGuestShare;
  mode: string;
}) {
  const { act, operate } = useFriendAction(thread.environmentId);
  const gt = useGT();
  const [pending, setPending] = useState<string | null>(null);
  const [expanded, setExpanded] = useState<string | null>(null);
  const name = useRecipient({ thread, share });
  const ids = { threadId: thread.threadId, shareId: share.id };
  return (
    <div className="messages-timeline-row-frame">
      <div className="chat-content-lane space-y-3 py-2 text-sm">
        {share.messages
          .filter((m) => m.status === "pending")
          .map((m) => {
            const body = displaySuggestion(m.text);
            const lines = body.split("\n", 6);
            const collapsed = expanded !== m.id && (body.length > 480 || lines.length > 5);
            const resolve = async (type: "send" | "dismiss") => {
              setPending(m.id);
              await act({ type, ...ids, guestMessageId: m.id });
              setPending(null);
            };
            return (
              <div key={m.id} className="space-y-2 border-s-2 border-border ps-3">
                <div className="flex items-center gap-1.5 text-xs font-medium text-secondary-label">
                  <UsersIcon className="size-3.5 shrink-0" />
                  <span className="truncate">{gt`Suggestion from ${{ name }}`}</span>
                </div>
                <p
                  dir="auto"
                  className="select-text whitespace-pre-wrap wrap-anywhere empty:hidden"
                >
                  {collapsed ? lines.slice(0, 5).join("\n").slice(0, 480) + "…" : body}
                </p>
                {collapsed ? (
                  <Button size="sm" variant="outline" onClick={() => setExpanded(m.id)}>
                    <T>Show full message</T>
                  </Button>
                ) : null}
                {m.attachments?.map((file) => (
                  <PendingFile key={file.id} file={file} environmentId={thread.environmentId} />
                ))}
                {operate ? (
                  <div className="flex flex-wrap items-center justify-end gap-2">
                    <span className="me-auto text-xs text-muted-foreground">{mode}</span>
                    <Button
                      size="sm"
                      variant="ghost"
                      disabled={pending !== null}
                      onClick={() => resolve("dismiss")}
                    >
                      <T>Dismiss</T>
                    </Button>
                    <Button
                      size="sm"
                      disabled={pending !== null || collapsed}
                      onClick={() => resolve("send")}
                    >
                      <T>Send</T>
                    </Button>
                  </div>
                ) : null}
              </div>
            );
          })}
      </div>
    </div>
  );
}
function Entrance({
  state,
  label,
  environmentId,
  other,
}: { label: string; other?: string | undefined } & Machine) {
  const gt = useGT();
  const { act, operate } = useFriendAction(environmentId);
  const [settingUp, setSettingUp] = useState(false);
  const [name, setName] = useState(state.name);
  const [publicNameDraft, setPublicNameDraft] = useState<string>();
  const { entrance } = state;
  const publicName =
    (!state.enabled && !state.friends.length ? publicNameDraft : undefined) ??
    entrance.public_name ??
    label
      .toLowerCase()
      .replace(/[^a-z0-9]+/g, "-")
      .slice(0, 63)
      .replace(/^-|-$/g, "");
  const status = {
    off: gt`Off`,
    stopping: gt`Closing the public address…`,
    cleanup_failed: gt`Sharing is paused. Noli will keep trying to close the public address.`,
    needs_login: gt`Sign in to Tailscale to continue.`,
    needs_approval: gt`Tailscale needs to allow Funnel once for your network.`,
    not_allowed: gt`Ask your network admin to allow HTTPS and Funnel on port 443.`,
    unsupported: gt`Tailscale Funnel is not supported on this control server.`,
    starting: gt`Getting a certificate and public address. This can take ten minutes.`,
    certificate_error: gt`Tailscale could not issue or renew the certificate.`,
    unavailable: gt`Check that this machine has a version of Noli Mesh that supports Friends.`,
    on: gt`${{ connected: state.connected }} connected`,
  }[entrance.state];
  const enable = async () => {
    if (await act({ type: "enable", name: name.trim(), publicName })) {
      setPublicNameDraft(undefined);
      setSettingUp(false);
    }
  };
  const url = entrance.approval_url;
  return (
    <>
      <SettingsRow
        title={gt`Share from ${{ label }}`}
        description={
          other && !state.enabled && entrance.state === "off"
            ? gt`Sharing is already on at ${{ other }}.`
            : status
        }
        control={
          <Switch
            aria-label={gt`Share from this machine`}
            checked={state.enabled || settingUp}
            disabled={!operate || (!!other && !state.enabled)}
            onCheckedChange={(next) => {
              if (state.enabled) void act({ type: "disable" });
              else setSettingUp(next);
            }}
          />
        }
      />
      {settingUp && !state.enabled ? (
        <div className="space-y-3 px-3 py-3 text-sm sm:px-4">
          <p>
            <T>
              The public name stays in public certificate records forever. Funnel approval can let
              other devices on this Tailscale network publish services. Friends can connect only
              while this machine is on.
            </T>
          </p>
          <label className="grid gap-1">
            <T>Your display name</T>
            <Input maxLength={40} value={name} onChange={(e) => setName(e.target.value)} />
          </label>
          <label className="grid gap-1">
            <T>Public name</T>
            <Input
              disabled={state.friends.length > 0}
              maxLength={63}
              value={publicName}
              onChange={(e) => setPublicNameDraft(e.target.value)}
            />
          </label>
          {state.friends.length ? (
            <p>
              <T>Remove all friends before changing the public name.</T>
            </p>
          ) : null}
          <Button
            disabled={!validName(name.trim()) || !validPublicName(publicName)}
            onClick={enable}
          >
            <T>Turn on sharing</T>
          </Button>
        </div>
      ) : null}
      {state.enabled ? (
        <SettingsRow
          title={gt`Your display name`}
          control={
            <div className="flex items-center gap-2">
              <Input
                aria-label={gt`Your display name`}
                maxLength={40}
                value={name}
                onChange={(e) => setName(e.target.value)}
              />
              <Button
                disabled={!operate || !validName(name.trim()) || name.trim() === state.name}
                onClick={enable}
              >
                <T>Save</T>
              </Button>
            </div>
          }
        />
      ) : null}
      {state.enabled && entrance.previousAddress && entrance.address ? (
        <p
          role="alert"
          className="py-2 text-sm"
        >{gt`Your address changed from ${{ old: entrance.previousAddress }}. Send your friends new invites.`}</p>
      ) : null}
      {state.enabled &&
      (entrance.address ||
        url ||
        ["certificate_error", "unavailable", "not_allowed", "needs_login"].includes(
          entrance.state,
        )) ? (
        <SettingsRow
          title={gt`Public name`}
          description={
            entrance.address ? (
              <span className="break-all">
                {entrance.address} · <AddressCheck check={entrance.check} />
              </span>
            ) : (
              publicName
            )
          }
          control={
            url?.startsWith("https://login.tailscale.com/") ? (
              <Button render={<a href={url} target="_blank" rel="noreferrer" />}>
                <T>Continue in Tailscale</T>
              </Button>
            ) : ["certificate_error", "unavailable", "not_allowed", "needs_login"].includes(
                entrance.state,
              ) || entrance.check === "unverified" ? (
              <Button
                variant="outline"
                disabled={!operate}
                onClick={() => act({ type: "enable", name: state.name, publicName })}
              >
                <T>Try again</T>
              </Button>
            ) : null
          }
        />
      ) : null}
    </>
  );
}
type WithHosts = Machine & { hosts: ReturnType<typeof useFriendHosts> };
const remoteShares = (state: FriendsState) => (state.mesh ?? state.offlineAccess)?.remote ?? [];
function useConfirmStop(hosts: WithHosts["hosts"], state: FriendsState) {
  const gt = useGT();
  return (
    question: string,
    remote: NonNullable<FriendsState["mesh"]>["remote"],
    local: FriendsState["shares"] = [],
  ) => {
    // Prefer the source's current count when we also have a direct connection.
    const counts = new Map<string, number>();
    for (const host of hosts) {
      if (!host.key || !host.state) continue;
      for (const share of host.state.shares) {
        if (share.gateway)
          counts.set(share.gateway + host.key + share.shareId + share.friendId, share.waiting);
      }
    }
    const { count: waiting, uncertain } =
      state.waiting ??
      waitingSuggestions([
        ...local,
        ...remote.map((row) => {
          const gateway = row.gateway ?? state.mesh?.key;
          const current = gateway && counts.get(gateway + row.machine + row.shareId + row.friendId);
          return typeof current === "number" ? { waiting: current } : row;
        }),
      ]);
    const lines = [question];
    if (waiting) lines.push(gt`Waiting suggestions to discard · ${{ waiting }}`);
    if (uncertain || (!state.manage && !state.waiting))
      lines.push(gt`The count may be out of date. Any waiting suggestions will be discarded.`);
    return requestConfirmDialog(lines.join("\n"));
  };
}
export function RemoveFriend({
  environmentId,
  state,
  friend,
  hosts,
}: WithHosts & { friend: FriendsState["friends"][number] }) {
  const gt = useGT();
  const { act, operate } = useFriendAction(environmentId);
  const name = friend.name ?? gt`Invitation pending`;
  const confirmStop = useConfirmStop(hosts, state);
  return (
    <Button
      size="sm"
      variant="outline"
      disabled={!operate}
      onClick={async () => {
        if (
          await confirmStop(
            gt`Remove ${{ name }} and stop sharing their threads?`,
            remoteShares(state).filter((row) => row.friendId === friend.id),
            state.shares.filter((share) => !share.gateway && share.friendId === friend.id),
          )
        )
          await act({ type: "remove", friendId: friend.id });
      }}
    >
      <T>Remove</T>
    </Button>
  );
}
function MachineAccess({
  state,
  environmentId,
  friendId,
  hosts,
}: WithHosts & { friendId: string }) {
  const gt = useGT();
  const { act, operate } = useFriendAction(environmentId);
  const confirmStop = useConfirmStop(hosts, state);
  const access = state.mesh ?? state.offlineAccess;
  if (!access) return null;
  const sources = new Map<string, string>();
  for (const row of [...access.remote, ...access.disabled])
    if (row.friendId === friendId) sources.set(row.machine, row.label);
  if (state.mesh)
    for (const h of hosts)
      if (h.key && h.key !== state.mesh.key && h.state?.mesh && h.state.allowed)
        sources.set(h.key, h.label);
  return (
    <>
      {Array.from(sources, ([machine, label]) => {
        const blocked = access.disabled.some(
          (row) => row.machine === machine && row.friendId === friendId,
        );
        const shares = access.remote.filter(
          (row) => row.friendId === friendId && row.machine === machine,
        );
        return (
          <div key={machine} className="space-y-1">
            <div className="flex items-center justify-between gap-2">
              <span className="truncate">{label}</span>
              <Switch
                aria-label={gt`Allow sharing from ${{ machine: label }}`}
                checked={!blocked}
                disabled={!operate}
                onCheckedChange={async (allowed) => {
                  if (
                    !allowed &&
                    shares.length &&
                    !(await confirmStop(
                      gt`Stop sharing these threads and block this machine?`,
                      shares,
                    ))
                  )
                    return;
                  await act({
                    type: "allowMachine",
                    machine,
                    label: label.slice(0, 128),
                    friendId,
                    allowed,
                  });
                }}
              />
            </div>
            {shares.map((row) => {
              const gateway = row.gateway ?? state.mesh?.key;
              return (
                <div key={row.shareId} className="flex items-center gap-2 ps-3 text-xs">
                  <span className="me-auto truncate">{row.title}</span>
                  <span className="text-muted-foreground">
                    {row.status === "checking"
                      ? gt`Checking…`
                      : row.status === "away" || (row.status === "ready" && !state.mesh?.online)
                        ? gt`Away`
                        : row.status === "attention"
                          ? gt`Needs attention`
                          : row.status === "update"
                            ? gt`Update required`
                            : row.status === "failed"
                              ? gt`Connection failed`
                              : gt`Ready`}
                  </span>
                  <Button
                    variant="ghost"
                    size="sm"
                    disabled={!operate || !gateway}
                    onClick={async () => {
                      if (gateway && (await confirmStop(gt`Stop sharing this thread?`, [row])))
                        await act({ type: "cancel", gateway, id: row.shareId });
                    }}
                  >
                    <T>Stop sharing</T>
                  </Button>
                </div>
              );
            })}
          </div>
        );
      })}
    </>
  );
}
function StopAll({ state, environmentId, hosts }: WithHosts) {
  const confirmStop = useConfirmStop(hosts, state);
  const gt = useGT();
  const { act, operate } = useFriendAction(environmentId);
  if (!operate || !(state.hosted || state.mesh?.hosted || state.mesh?.remote.length)) return null;
  return (
    <SettingsRow
      title={gt`Stop all sharing`}
      description={gt`End every thread shared from or through this machine.`}
      control={
        <Button
          variant="outline"
          onClick={async () => {
            if (
              await confirmStop(
                gt`Stop sharing every thread on this machine?`,
                remoteShares(state),
                state.shares,
              )
            )
              await act({ type: "stopAll" });
          }}
        >
          <T>Stop all sharing</T>
        </Button>
      }
    />
  );
}
function ManageFriends({ environmentId, state, hosts }: WithHosts) {
  const stop = useStopSharing(environmentId);
  const gt = useGT();
  const { act, operate } = useFriendAction(environmentId);
  const { copy, link } = useCopyInvite(state);
  return (
    <>
      {state.friends.map((f) => {
        const shares = state.shares.filter((s) => !s.gateway && s.friendId === f.id);
        const remote = remoteShares(state).find((r) => r.friendId === f.id);
        const name = f.name ?? gt`Invitation pending`;
        return (
          <div key={f.id} className="space-y-2 px-3 py-3 text-sm sm:px-4">
            <div className="flex flex-wrap items-center gap-2">
              <div className="me-auto">
                <strong>{name}</strong>
                <div className="text-xs text-muted-foreground">
                  {f.joinedAt
                    ? gt`Joined ${{ date: new Date(f.joinedAt).toLocaleDateString() }}`
                    : gt`Expires ${{ date: new Date(f.expiresAt).toLocaleDateString() }}`}
                  {f.invitedBy ? gt` · Invited by ${{ by: f.invitedBy }}` : null}
                  {f.unpaired ? (
                    <>
                      {" "}
                      · <T>No longer paired</T>
                    </>
                  ) : null}
                </div>
              </div>
              {!f.joinedAt ? (
                <Button
                  size="sm"
                  variant="outline"
                  disabled={
                    !operate ||
                    !state.entrance.address ||
                    remote?.status === "checking" ||
                    remote?.status === "failed"
                  }
                  onClick={async () => {
                    const secret = newSecret();
                    if (await act({ type: "renew", friendId: f.id, secret }))
                      await copy(secret, shares[0]?.title ?? remote?.title ?? "");
                  }}
                >
                  <T>Copy new invite</T>
                </Button>
              ) : null}
              <RemoveFriend hosts={hosts} environmentId={environmentId} state={state} friend={f} />
            </div>
            <MachineAccess
              hosts={hosts}
              state={state}
              environmentId={environmentId}
              friendId={f.id}
            />
            {shares.map((s) => (
              <div key={s.shareId} className="flex items-center justify-between gap-2">
                <span className="truncate">{s.title}</span>
                <Button
                  size="sm"
                  variant="ghost"
                  disabled={!operate}
                  onClick={() => stop(s.threadId, s.shareId, s.waiting)}
                >
                  <T>Stop sharing</T>
                </Button>
              </div>
            ))}
          </div>
        );
      })}
      {link}
    </>
  );
}
function ConnectionList({ state, environmentId }: Machine) {
  const gt = useGT();
  const { act, operate } = useFriendAction(environmentId);
  return (
    <>
      {state.connections.map((c) => (
        <SettingsRow
          key={c.address}
          title={c.name}
          description={
            c.address +
            " · " +
            (c.status === "online"
              ? gt`Connected`
              : c.status === "joining"
                ? gt`Waiting`
                : c.status === "offline"
                  ? gt`Offline`
                  : gt`Ask for a new invite.`)
          }
          control={
            <Button
              variant="outline"
              size="sm"
              disabled={!operate || !state.join}
              onClick={async () => {
                if (
                  await requestConfirmDialog(
                    gt`Forget this connection? You will need a new invite.`,
                  )
                )
                  await act({ type: "forget", address: c.address });
              }}
            >
              <T>Remove</T>
            </Button>
          }
        />
      ))}
    </>
  );
}
export function FriendsSettings() {
  const hosts = useFriendHosts();
  const { scope } = useSettingsScope();
  const gt = useGT();
  const id =
    scope.kind === "environment"
      ? scope.environmentId
      : scope.environmentIds.length === 1
        ? scope.environmentIds[0]
        : null;
  const host = hosts.find((h) => h.environmentId === id);
  const state = host?.state;
  const other = hosts.find((h) => h.environmentId !== id && h.state?.enabled);
  return (
    <SettingsPageContainer>
      <SettingsSection id="friends" title={gt`Shared with me`}>
        {!id ? (
          <p>
            <T>Choose one machine to manage Friends.</T>
          </p>
        ) : !host || !state?.allowed ? (
          <p>
            <T>Friends is unavailable on this machine.</T>
          </p>
        ) : (
          <>
            <SettingsRow
              title={gt`Join on ${{ machine: host.label }}`}
              control={
                <Button
                  variant="outline"
                  disabled={!state.join}
                  onClick={() => openFriends({ type: "join", environmentId: id })}
                >
                  <T>Open an invite</T>
                </Button>
              }
            />
            <ConnectionList environmentId={id} state={state} />
          </>
        )}
      </SettingsSection>
      {id &&
      host &&
      state?.allowed &&
      (state.manage || state.hosted || state.mesh?.hosted || !!state.mesh?.remote.length) ? (
        <SettingsSection id="friends-sharing" title={gt`Sharing`}>
          {state.manage ? (
            <>
              <Entrance
                key={id + state.name}
                environmentId={id}
                label={host.label}
                state={state}
                other={other?.label}
              />
              <ManageFriends hosts={hosts} environmentId={id} state={state} />
            </>
          ) : null}
          <StopAll hosts={hosts} environmentId={id} state={state} />
        </SettingsSection>
      ) : null}
    </SettingsPageContainer>
  );
}
