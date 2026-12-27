import { FriendAsset, FriendMedia } from "./FriendAsset";
import { htmlRenderFromToolItem } from "@noli/shared/toolOutput";
import { randomUUID } from "../../lib/utils";
import { useAtomValue } from "@effect/atom-react";
import type { FriendTarget } from "@noli/client-runtime/state/friends";
import {
  FriendName,
  FriendsError,
  type FriendDelivery,
  parseFriendInvite,
  type EnvironmentId,
  type FriendInvite,
  type FriendsState,
  type ThreadGuestShare,
} from "@noli/contracts";
import * as Schema from "effect/Schema";
import { T, useGT } from "gt-react";
import { useRef, useState, useEffect } from "react";
import { requestConfirmDialog } from "../../confirmDialog";
import {
  friends,
  openFriends,
  useFriendsDialog,
  useFriendHosts,
  useFriendAction,
} from "../../state/friends";
import { localEnvironmentIdAtom } from "../../state/primaryEnvironment";
import { useEnvironmentQuery } from "../../state/query";
import { ReadOnlyThreadTimeline } from "../chat/ReadOnlyThreadTimeline";
import type { TurnItemSource } from "../chat/timelineRowContext";
import { Button } from "../ui/button";
import { Dialog, DialogContent, DialogTitle } from "../ui/dialog";
import { Input } from "../ui/input";
import { Textarea } from "../ui/textarea";
import { SidebarMenuButton } from "../ui/sidebar";
import { useShareOffers } from "../../state/friendOffers";
import { RemoveFriend, ShareThread } from "./Sharing";

const validName = Schema.is(FriendName);
const isFriendsError = Schema.is(FriendsError);
type Host = { environmentId: EnvironmentId; label: string; state: FriendsState };
type Connection = FriendsState["connections"][number];

function openThreadOn(environmentId: EnvironmentId) {
  return (address: string, shareId: FriendTarget["shareId"]) => {
    openFriends({ type: "read", target: { environmentId, address, shareId } });
  };
}
function DeliveryRow({
  item,
  environmentId,
  address,
}: {
  item: FriendDelivery;
  environmentId: EnvironmentId;
  address: string;
}) {
  const { act, operate } = useFriendAction(environmentId);
  const gt = useGT();
  const key = { address, shareId: item.shareId, id: item.id };
  const failed = item.status === "failed";
  return (
    <div className="min-w-0 space-y-1 px-2 py-1 text-xs">
      <p className="truncate font-medium">{item.id === "leave" ? gt`Leave` : item.title}</p>
      <p className="text-muted-foreground" role="status">
        {failed || item.status === "unsent" ? gt`Not sent` : gt`Waiting`}
      </p>
      {item.text ? (
        <p className="max-h-24 select-text overflow-y-auto whitespace-pre-wrap wrap-anywhere">
          {item.text}
        </p>
      ) : null}
      {item.files.length ? <p className="truncate">{item.files.join(", ")}</p> : null}
      {failed ? (
        <Button
          size="sm"
          variant="outline"
          disabled={!operate}
          onClick={() => act({ type: "retry", ...key })}
        >
          <T>Retry</T>
        </Button>
      ) : null}
      {failed || item.status === "unsent" ? (
        <Button
          size="sm"
          variant="ghost"
          disabled={!operate}
          onClick={() => act({ type: "discard", ...key })}
        >
          <T>Dismiss</T>
        </Button>
      ) : null}
    </div>
  );
}
function InboxRows({
  environmentId,
  state,
  hosts,
}: Host & { hosts: ReturnType<typeof useFriendHosts> }) {
  const gt = useGT();
  const open = openThreadOn(environmentId);
  const { act } = useFriendAction(environmentId);
  return (
    <>
      {state.friends
        .filter((f) => f.joinedAt && !f.seen)
        .map((f) => (
          <div className="space-y-1 px-2 py-1 text-xs" key={f.id}>
            <p>{gt`${{ name: f.name ?? "" }} joined. Is this who you invited?`}</p>
            <Button size="sm" variant="ghost" onClick={() => act({ type: "seen", friendId: f.id })}>
              <T>Yes</T>
            </Button>
            <RemoveFriend hosts={hosts} environmentId={environmentId} state={state} friend={f} />
          </div>
        ))}
      {state.connections.map((c) =>
        c.deliveries
          ?.filter((d) => d.status === "unsent" || d.status === "failed" || d.id === "leave")
          .map((d) => (
            <DeliveryRow
              key={c.address + d.shareId + d.id}
              item={d}
              environmentId={environmentId}
              address={c.address}
            />
          )),
      )}
      {state.connections.map((c) =>
        c.threads
          .filter(
            (t) =>
              !c.deliveries?.some(
                (d) => d.shareId === t.shareId && d.id === "leave" && d.status === "pending",
              ),
          )
          .map((t) => (
            <SidebarMenuButton
              key={c.address + t.shareId}
              onClick={() => open(c.address, t.shareId)}
            >
              <span className="min-w-0 truncate">
                {!c.opened.includes(t.shareId) ? <strong>● </strong> : null}
                {t.title}
              </span>
              <span className="truncate text-xs text-muted-foreground">
                {t.unavailable && c.status === "online"
                  ? gt`Not available right now`
                  : c.status === "online"
                    ? gt`Shared by ${{ name: c.name }}`
                    : gt`${{ name: c.name }} · Offline`}
              </span>
            </SidebarMenuButton>
          )),
      )}
    </>
  );
}
export function FriendsInbox() {
  const hosts = useFriendHosts();
  return (
    <>
      {hosts.map((h) =>
        h.state ? (
          <InboxRows
            hosts={hosts}
            key={h.environmentId}
            environmentId={h.environmentId}
            label={h.label}
            state={h.state}
          />
        ) : null,
      )}
    </>
  );
}

function Join({
  environmentId,
  state,
  label,
  invite,
}: { invite?: FriendInvite | undefined } & Host) {
  const gt = useGT();
  const [raw, setRaw] = useState("");
  const [name, setName] = useState(state.name);
  const [joining, setJoining] = useState(false);
  const parsed = invite ?? parseFriendInvite(raw.trim());
  const hosts = useFriendHosts();
  const self = !!parsed && hosts.some((h) => h.state?.entrance.address === parsed.address);
  const { act, operate } = useFriendAction(environmentId);
  const existing = state.connections.find((c) => c.address === parsed?.address);
  const known =
    !joining && existing && (existing.status === "online" || existing.status === "offline");
  const thread =
    existing?.threads.find((t) => t.title === parsed?.title) ??
    (joining ? existing?.threads[0] : undefined);
  const open = openThreadOn(environmentId);
  if (joining && existing && thread && existing.status === "online")
    return (
      <FriendThread
        key={thread.shareId}
        target={{ environmentId, address: existing.address, shareId: thread.shareId }}
        owner={existing}
      />
    );
  return (
    <>
      <DialogTitle>{gt`Join on ${{ label }}`}</DialogTitle>
      {!invite ? (
        <Input
          aria-label={gt`Invite link`}
          placeholder={gt`Paste an invite link`}
          autoComplete="off"
          value={raw}
          onChange={(e) => {
            setRaw(e.target.value);
            setJoining(false);
          }}
        />
      ) : null}
      {!parsed && raw ? (
        <p role="alert">
          <T>This invite link is invalid.</T>
        </p>
      ) : null}
      {parsed ? (
        <>
          <p
            className="text-sm break-words"
            dir="auto"
          >{gt`${{ name: parsed.name }} shared “${{ title: parsed.title }}” with you.`}</p>
          <p className="text-xs text-muted-foreground">{parsed.address}</p>
          {self ? (
            <p role="status">
              <T>This is your own invite.</T>
            </p>
          ) : known ? (
            thread ? (
              <Button onClick={() => open(existing.address, thread.shareId)}>{thread.title}</Button>
            ) : (
              <p role="status">
                <T>Already connected. Ask the owner to share this thread with you.</T>
              </p>
            )
          ) : joining ? (
            <p role="status">
              {existing?.status === "online"
                ? gt`The thread will appear here when it’s shared.`
                : existing?.status === "used" || existing?.status === "removed"
                  ? gt`Ask for a new invite.`
                  : gt`Waiting for ${{ name: parsed.name }}’s machine. Noli will keep trying.`}
            </p>
          ) : (
            <>
              <label className="grid gap-1 text-sm">
                <T>Your display name</T>
                <Input maxLength={40} value={name} onChange={(e) => setName(e.target.value)} />
              </label>
              <Button
                disabled={!operate || !state.join || !validName(name.trim())}
                onClick={async () => {
                  setJoining(true);
                  if (!(await act({ type: "join", invite: parsed, name: name.trim() })))
                    setJoining(false);
                }}
              >
                <T>Join</T>
              </Button>
            </>
          )}
        </>
      ) : null}
    </>
  );
}
const fileData = (file: File) =>
  new Promise<string>((resolve, reject) => {
    const reader = new FileReader();
    reader.onerror = () => reject(reader.error);
    reader.onload = () => resolve(String(reader.result).split(",")[1] ?? "");
    reader.readAsDataURL(file);
  });
type Draft = { text: string; files: File[]; id: string };
const drafts = new Map<string, Draft>();
function Suggest({
  away,
  target,
  messages,
  deliveries,
}: {
  target: FriendTarget;
  away: boolean;
  deliveries: readonly FriendDelivery[];
  messages: ThreadGuestShare["messages"];
}) {
  const gt = useGT();
  const { act, operate } = useFriendAction(target.environmentId);
  const key = JSON.stringify(target);
  const [draft, setDraft] = useState(
    () => drafts.get(key) ?? { text: "", files: [], id: randomUUID() },
  );
  const [busy, setBusy] = useState(false);
  const [failed, setFailed] = useState(false);
  const picker = useRef<HTMLInputElement>(null);
  const update = (text: string, files: File[]) => {
    const next = { text, files, id: randomUUID() };
    if (text || files.length) {
      drafts.delete(key);
      if (drafts.size >= 12) {
        const first = drafts.keys().next();
        if (!first.done) drafts.delete(first.value);
      }
      drafts.set(key, next);
    } else drafts.delete(key);
    setDraft(next);
    setFailed(false);
  };
  const outstanding = deliveries.filter(
    (d) =>
      d.shareId === target.shareId &&
      d.id !== "leave" &&
      d.status !== "unsent" &&
      !messages.some((m) => m.id === target.shareId + ":" + d.id),
  );
  const full = messages.filter((m) => m.status === "pending").length + outstanding.length >= 3;
  const invalid =
    draft.files.length > 4 || draft.files.reduce((sum, f) => sum + f.size, 0) > 10485760;
  const submit = async () => {
    if (away) return;
    setBusy(true);
    try {
      const files = await Promise.all(
        draft.files.map(async (f) => ({ name: f.name, mimeType: f.type, data: await fileData(f) })),
      );
      if (
        await act({
          type: "suggest",
          address: target.address,
          shareId: target.shareId,
          suggestion: { id: draft.id, text: draft.text, files },
        })
      )
        update("", []);
    } catch {
      setFailed(true);
    } finally {
      setBusy(false);
    }
  };
  return (
    <div className="chat-composer-lane shrink-0 py-2">
      <div className="chat-content-lane space-y-2">
        <div className="max-h-24 overflow-y-auto text-xs text-muted-foreground">
          {busy && !outstanding.some((d) => d.id === draft.id) ? (
            <p role="status" className="truncate">
              {gt`Waiting`} · {draft.text || draft.files[0]?.name}
            </p>
          ) : null}
          {outstanding.map((d) => (
            <DeliveryRow
              key={d.id}
              item={d}
              environmentId={target.environmentId}
              address={target.address}
            />
          ))}
          {messages.map((m) => (
            <div key={m.id} className="flex gap-2">
              <span>
                {m.status === "sent"
                  ? gt`Sent`
                  : m.status === "dismissed"
                    ? gt`Dismissed`
                    : gt`Waiting`}
              </span>
              <span className="truncate">{m.text || m.attachments?.[0]?.name}</span>
            </div>
          ))}
        </div>
        <Textarea
          aria-label={gt`Suggest a message`}
          placeholder={gt`Suggest a message. The owner decides whether to send it.`}
          rows={2}
          maxLength={4000}
          disabled={!operate || busy}
          value={draft.text}
          onChange={(e) => update(e.target.value, draft.files)}
        />
        {full ? (
          <p className="text-xs text-muted-foreground">
            <T>You have three suggestions waiting. The owner needs to send or dismiss one first.</T>
          </p>
        ) : null}
        {failed || invalid ? (
          <p role="alert">
            <T>Choose up to four readable files, 10 MB total.</T>
          </p>
        ) : null}
        <div className="flex items-center gap-2">
          <input
            ref={picker}
            hidden
            type="file"
            multiple
            onChange={(e) => {
              update(draft.text, [...draft.files, ...Array.from(e.target.files ?? [])]);
              e.target.value = "";
            }}
          />
          <Button
            size="sm"
            variant="outline"
            disabled={busy}
            onClick={() => picker.current?.click()}
          >
            <T>Attach files</T>
          </Button>
          <span className="me-auto min-w-0 truncate text-xs">
            {draft.files.map((f) => f.name).join(", ")}
          </span>
          {draft.files.length ? (
            <Button
              size="sm"
              variant="ghost"
              disabled={busy}
              onClick={() => update(draft.text, [])}
            >
              <T>Clear</T>
            </Button>
          ) : null}
          <Button
            disabled={
              !operate ||
              away ||
              busy ||
              invalid ||
              (!draft.text.trim() && !draft.files.length) ||
              full
            }
            size="sm"
            onClick={submit}
          >
            <T>Suggest</T>
          </Button>
        </div>
      </div>
    </div>
  );
}
const emptyUrls = new Map<string, string>();
const noUrls = () => emptyUrls;
const ignore = () => null;
function friendSource(target: FriendTarget, label: string): TurnItemSource {
  return {
    inlineDiff: true,
    media: (item) => <FriendMedia key={item.id} target={target} item={item} />,
    outputImage: (itemId, index) => (
      <FriendAsset
        key={index}
        target={target}
        itemId={itemId}
        kind="tool"
        source={String(index)}
        name={label}
      />
    ),
    commandOutput: ({ itemId }) =>
      friends.output({
        environmentId: target.environmentId,
        input: { address: target.address, shareId: target.shareId, itemId },
      }),
    detail: ({ itemId }) =>
      friends.item({
        environmentId: target.environmentId,
        input: { address: target.address, shareId: target.shareId, itemId },
      }),
  };
}

function FriendThread({ target, owner }: { target: FriendTarget; owner: Connection }) {
  const gt = useGT();
  const { act, operate } = useFriendAction(target.environmentId);
  const query = useEnvironmentQuery(friends.thread(target));
  const { address, shareId } = target;
  const opened = owner.opened.includes(shareId);
  const recorded = useRef(false);
  const loaded = !!query.data?.thread.projection;
  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- a successful join opens the thread without a sidebar click
  useEffect(() => {
    if (opened || !loaded || recorded.current) return;
    recorded.current = true;
    void act({ type: "opened", address, shareId });
  }, [opened, loaded, act, address, shareId]);
  const view = query.data;
  const needsUpdate = isFriendsError(query.failure) && query.failure.reason === "update";
  const projection = view?.thread.projection;
  const away = owner.threads.find((t) => t.shareId === shareId)?.unavailable;
  const source = friendSource(target, gt`Tool output image`);
  return (
    <div
      data-chat-canvas
      className="flex h-[80dvh] min-h-0 flex-col gap-2 [--chat-lane-inset-end:0px] [--chat-lane-inset-start:0px] [--chat-timeline-gutter:0px]"
    >
      <div className="flex items-center justify-between gap-2 pe-10">
        <div className="min-w-0">
          <DialogTitle>{gt`Shared by ${{ name: owner.name }}`}</DialogTitle>
          <p className="truncate text-xs text-muted-foreground">{projection?.thread.title}</p>
        </div>
        <Button
          size="sm"
          variant="outline"
          disabled={!operate}
          onClick={async () => {
            if (
              (await requestConfirmDialog(gt`Leave this shared thread?`)) &&
              (await act({ type: "leave", address: target.address, shareId: target.shareId }))
            ) {
              drafts.delete(JSON.stringify(target));
              openFriends(null);
            }
          }}
        >
          <T>Leave</T>
        </Button>
      </div>
      {away ? (
        <p role="status" className="text-sm text-muted-foreground">
          <T>Not available right now</T>
        </p>
      ) : needsUpdate ? (
        <div role="alert">
          <p>
            <T>Update Noli to see this thread.</T>
          </p>
          {owner.version && owner.localVersion ? (
            <p className="text-sm text-muted-foreground">
              {owner.name} · {owner.version} / {gt`You`} · {owner.localVersion}
            </p>
          ) : null}
        </div>
      ) : query.error || view?.error ? (
        <Button variant="outline" onClick={query.refresh}>
          <T>Connection lost · Try again</T>
        </Button>
      ) : null}
      {!projection ? (
        needsUpdate || query.error ? null : (
          <p role="status">
            <T>Waiting for the thread…</T>
          </p>
        )
      ) : (
        <ReadOnlyThreadTimeline
          threadKey={"friend-" + encodeURIComponent(JSON.stringify(target))}
          projection={projection}
          turnItemSource={source}
          attachmentUrls={noUrls}
          onImageExpand={ignore}
          onFileOpen={ignore}
          renderHtmlRender={(row) => {
            const item = projection.visibleTurnItems.find(
              (r) =>
                r.item.type === "dynamic_tool" &&
                htmlRenderFromToolItem(r.item)?.attachmentId === row.htmlRender.attachmentId,
            );
            return item ? (
              <FriendAsset
                key={item.sourceItemId}
                target={target}
                itemId={item.sourceItemId}
                kind="visual"
                source=""
                name={row.htmlRender.title}
              />
            ) : null;
          }}
          historyControls={
            view?.thread.historyCursor
              ? {
                  hasMoreHistory: true,
                  loading: view.history.loading,
                  error: view.history.failed ? gt`Could not load earlier turns.` : null,
                  onLoadEarlier: view.loadEarlier,
                }
              : undefined
          }
        >
          {() => (
            <Suggest
              away={!!away || owner.status !== "online"}
              target={target}
              messages={view.suggestions}
              deliveries={owner.deliveries ?? []}
            />
          )}
        </ReadOnlyThreadTimeline>
      )}
    </div>
  );
}
function temporarilyUnavailable(owner: Connection | undefined | null, id: FriendTarget["shareId"]) {
  if (!owner || (owner.status !== "online" && owner.status !== "offline")) return false;
  return (
    owner.opened.includes(id) ||
    owner.deliveries?.some(
      (item) => item.shareId === id && (item.status === "pending" || item.status === "waiting"),
    )
  );
}

export function FriendsDialogs() {
  const surface = useFriendsDialog((s) => s.surface);
  const hosts = useFriendHosts();
  useShareOffers(hosts);
  const local = useAtomValue(localEnvironmentIdAtom);
  if (!surface) return null;
  const id =
    surface.type === "join"
      ? (surface.environmentId ?? local)
      : surface.type === "share"
        ? surface.thread.environmentId
        : surface.target.environmentId;
  const host = hosts.find((h) => h.environmentId === id);
  const state = host?.state;
  const owner =
    surface.type === "read"
      ? state?.connections.find((c) => c.address === surface.target.address)
      : null;
  return (
    <Dialog
      open
      onOpenChange={(open) => {
        if (!open) openFriends(null);
      }}
    >
      <DialogContent
        className={
          surface.type === "read" || (surface.type === "join" && !!state?.connections.length)
            ? "sm:max-w-4xl"
            : "sm:max-w-md"
        }
      >
        <div className="flex min-h-0 flex-col gap-3 overflow-y-auto p-5">
          {!host || !state || !state.allowed ? (
            <DialogTitle>
              <T>Friends is unavailable on this machine.</T>
            </DialogTitle>
          ) : surface.type === "share" ? (
            <ShareThread thread={surface.thread} title={surface.title} state={state} />
          ) : surface.type === "join" ? (
            <Join
              key={surface.requestId ?? id}
              environmentId={host.environmentId}
              state={state}
              label={host.label}
              invite={surface.invite}
            />
          ) : owner?.threads.some((t) => t.shareId === surface.target.shareId) ? (
            <FriendThread target={surface.target} owner={owner} key={surface.target.shareId} />
          ) : temporarilyUnavailable(owner, surface.target.shareId) ? (
            <DialogTitle>
              <T>Not available right now</T>
            </DialogTitle>
          ) : (
            <DialogTitle>
              <T>This thread is no longer shared.</T>
            </DialogTitle>
          )}
        </div>
      </DialogContent>
    </Dialog>
  );
}
