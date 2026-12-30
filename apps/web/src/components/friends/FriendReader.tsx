import { FriendAsset, FriendMedia } from "./FriendAsset";
import { htmlRenderFromToolItem } from "@noli/shared/toolOutput";
import { Link, useNavigate } from "@tanstack/react-router";
import { UsersIcon } from "lucide-react";
import { isElectron } from "../../env";
import { useClientSettings, useClientSettingsHydrationStatus } from "../../hooks/useSettings";
import { useStableCallback } from "../../hooks/useStableCallback";
import {
  WorkspaceBreadcrumb,
  WorkspaceBreadcrumbItem,
  WorkspaceBreadcrumbSeparator,
} from "../WorkspaceBreadcrumb";
import { WorkspacePageHeader } from "../WorkspacePageHeader";
import { SidebarInset } from "../ui/sidebar";
import {
  clearFriendDraft,
  DeliveryRow,
  FriendComposer,
  FriendSuggestions,
  outstandingDeliveries,
} from "./FriendComposer";
import { useAtomValue } from "@effect/atom-react";
import type { FriendTarget } from "@noli/client-runtime/state/friends";
import type { EnvironmentId } from "@noli/contracts/baseSchemas";
import {
  FriendName,
  FriendsError,
  parseFriendInvite,
  type FriendInvite,
  type FriendsState,
} from "@noli/contracts/friends";
import * as Schema from "effect/Schema";
import { T, useGT } from "gt-react";
import { useRef, useState, useEffect } from "react";
import { requestConfirmDialog } from "../../confirmDialog";
import {
  friends,
  friendLocation,
  friendRouteId,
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
import { useShareOffers } from "../../state/friendOffers";
import { RemoveFriend, ShareThread } from "./Sharing";

const validName = Schema.is(FriendName);
const isFriendsError = Schema.is(FriendsError);
type Host = { environmentId: EnvironmentId; label: string; state: FriendsState };
type Connection = FriendsState["connections"][number];

function useOpenSharedThread(environmentId: EnvironmentId) {
  const navigate = useNavigate();
  return useStableCallback((address: string, shareId: FriendTarget["shareId"]) => {
    openFriends(null);
    void navigate(friendLocation({ environmentId, address, shareId }));
  });
}
function InboxRows({
  environmentId,
  state,
  hosts,
}: Host & { hosts: ReturnType<typeof useFriendHosts> }) {
  const gt = useGT();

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
          ?.filter(
            (d) =>
              d.id === "leave" ||
              ((d.status === "unsent" || d.status === "failed") &&
                !c.threads.some((t) => t.shareId === d.shareId)),
          )
          .map((d) => (
            <DeliveryRow
              key={c.address + d.shareId + d.id}
              item={d}
              environmentId={environmentId}
              address={c.address}
            />
          )),
      )}
    </>
  );
}
export function FriendsNotices() {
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
  const open = useOpenSharedThread(environmentId);
  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- navigate when the host publishes the joined thread
  useEffect(() => {
    if (joining && existing?.status === "online" && thread) open(existing.address, thread.shareId);
  }, [joining, existing, thread, open]);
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
          <p className="text-xs text-muted-foreground wrap-anywhere">{parsed.address}</p>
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
                ? gt`The thread will appear in your inbox when it’s shared.`
                : existing?.status === "used" || existing?.status === "removed"
                  ? gt`Ask for a new invite.`
                  : gt`Waiting for ${{ name: parsed.name }}’s machine. Noli will keep trying.`}
            </p>
          ) : (
            <>
              <p className="text-sm text-muted-foreground">
                <T>Your suggestions go to the owner for review before the agent sees them.</T>
              </p>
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
  const navigate = useNavigate();
  const query = useEnvironmentQuery(friends.thread(target));
  const { address, shareId } = target;
  const opened = owner.opened.includes(shareId);
  const recorded = useRef(false);
  const loaded = !!query.data?.thread.projection;
  // oxlint-disable-next-line noli/no-unreasoned-state-sync -- a successful join opens the thread without a sidebar click
  useEffect(() => {
    if (!operate || opened || !loaded || recorded.current) return;
    recorded.current = true;
    void act({ type: "opened", address, shareId });
  }, [operate, opened, loaded, act, address, shareId]);
  const view = query.data;
  const needsUpdate = isFriendsError(query.failure) && query.failure.reason === "update";
  const projection = view?.thread.projection;
  const summary = owner.threads.find((t) => t.shareId === shareId);
  const away = !!summary?.unavailable || owner.status !== "online";
  const messages = view?.suggestions ?? [];
  const deliveries = outstandingDeliveries(target, owner.deliveries ?? [], messages);
  const source = friendSource(target, gt`Tool output image`);
  return (
    <div data-chat-canvas className="flex min-h-0 min-w-0 flex-1 flex-col">
      <WorkspacePageHeader electron={isElectron} className="relative bg-background">
        <WorkspaceBreadcrumb ariaLabel={gt`Thread breadcrumb`} className="flex-1 overflow-hidden">
          <WorkspaceBreadcrumbItem className="max-w-[45%] gap-1.5">
            <UsersIcon className="size-4 shrink-0" />
            <span className="hidden truncate sm:block">{gt`Shared by ${{ name: owner.name }}`}</span>
            <span className="truncate sm:hidden" aria-label={gt`Shared by ${{ name: owner.name }}`}>
              {owner.name}
            </span>
          </WorkspaceBreadcrumbItem>
          <WorkspaceBreadcrumbSeparator />
          <WorkspaceBreadcrumbItem current>
            <h1 className="truncate" dir="auto">
              {projection?.thread.title ?? summary?.title}
            </h1>
          </WorkspaceBreadcrumbItem>
        </WorkspaceBreadcrumb>
        <div className="[-webkit-app-region:no-drag]">
          <Button
            size="sm"
            variant="ghost"
            disabled={!operate}
            onClick={async () => {
              if (
                (await requestConfirmDialog(gt`Leave this shared thread?`, {
                  confirmLabel: gt`Leave`,
                })) &&
                (await act({ type: "leave", address: target.address, shareId: target.shareId }))
              ) {
                clearFriendDraft(target);
                void navigate({ to: "/", replace: true });
              }
            }}
          >
            <T>Leave</T>
          </Button>
        </div>
      </WorkspacePageHeader>
      {!projection ? (
        <div className="m-auto max-w-full overflow-y-auto px-5 text-center text-sm text-muted-foreground">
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
          ) : (
            <p role="status">
              <T>Waiting for the thread…</T>
            </p>
          )}
          {deliveries
            .filter((d) => d.status === "failed" || d.status === "unsent")
            .map((item) => (
              <DeliveryRow
                key={item.id}
                item={item}
                environmentId={target.environmentId}
                address={address}
              />
            ))}
        </div>
      ) : (
        <>
          {query.error || view.error ? (
            <div className="mx-auto">
              <Button variant="ghost" onClick={query.refresh}>
                <T>Connection lost · Try again</T>
              </Button>
            </div>
          ) : null}
          <ReadOnlyThreadTimeline
            conversationLabel={gt`Conversation`}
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
            emptyDescription={
              <T>Your suggestions go to the owner for review before the agent sees them.</T>
            }
            renderFooter={() =>
              messages.length || deliveries.length ? (
                <FriendSuggestions
                  target={target}
                  messages={messages}
                  deliveries={deliveries}
                  name={owner.name}
                />
              ) : null
            }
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
            {({ scrollToEnd, scrollToEndShown }) => (
              <FriendComposer
                target={target}
                name={owner.name}
                away={away}
                onSend={scrollToEnd}
                scrollToEndShown={scrollToEndShown}
                pending={
                  messages.filter((m) => m.status === "pending").length +
                  deliveries.filter((d) => d.status !== "unsent").length
                }
              />
            )}
          </ReadOnlyThreadTimeline>
        </>
      )}
    </div>
  );
}

export function FriendThreadPage({
  viaEnvironmentId,
  sharedId,
}: {
  viaEnvironmentId: string;
  sharedId: string;
}) {
  const gt = useGT();
  const hydrationStatus = useClientSettingsHydrationStatus();
  const friendsEnabled = useClientSettings((settings) => settings.friendsEnabled);
  const host = useFriendHosts().find((h) => h.environmentId === viaEnvironmentId);
  const state = host?.state;
  const owner = state?.connections.find((c) =>
    c.threads.some((t) => friendRouteId(c.address, t.shareId) === sharedId),
  );
  const thread = owner?.threads.find((t) => friendRouteId(owner.address, t.shareId) === sharedId);
  const unavailable =
    !host ||
    state?.connections.some(
      (c) =>
        (c.status === "online" || c.status === "offline") &&
        (c.opened.some((id) => friendRouteId(c.address, id) === sharedId) ||
          c.deliveries?.some(
            (d) =>
              friendRouteId(c.address, d.shareId) === sharedId &&
              (d.status === "pending" || d.status === "waiting"),
          )),
    );
  return (
    <SidebarInset className="h-dvh min-h-0 overflow-hidden overscroll-y-none">
      {hydrationStatus === "pending" ? (
        <WorkspacePageHeader electron={isElectron}>
          <UsersIcon className="size-4" />
        </WorkspacePageHeader>
      ) : !friendsEnabled ? (
        <>
          <WorkspacePageHeader electron={isElectron}>
            <UsersIcon className="size-4" />
          </WorkspacePageHeader>
          <div className="m-auto flex flex-col items-center gap-3 px-5 text-center">
            <p role="status" className="text-sm text-muted-foreground">
              <T>Turn on Friends in Settings → Labs to view shared threads.</T>
            </p>
            <Button
              size="sm"
              variant="outline"
              render={<Link to="/settings/labs" hash="friends-beta" />}
            >
              <T>Open Labs</T>
            </Button>
          </div>
        </>
      ) : host && owner && thread ? (
        <FriendThread
          key={viaEnvironmentId + sharedId}
          target={{
            environmentId: host.environmentId,
            address: owner.address,
            shareId: thread.shareId,
          }}
          owner={owner}
        />
      ) : (
        <>
          <WorkspacePageHeader electron={isElectron}>
            <UsersIcon className="size-4" />
          </WorkspacePageHeader>
          <p role="status" className="m-auto px-5 text-center text-sm text-muted-foreground">
            {unavailable
              ? gt`Not available right now`
              : !state
                ? gt`Waiting for the thread…`
                : gt`This thread is no longer shared.`}
          </p>
        </>
      )}
    </SidebarInset>
  );
}

export function FriendsDialogs() {
  const hydrationStatus = useClientSettingsHydrationStatus();
  const friendsEnabled = useClientSettings((settings) => settings.friendsEnabled);
  const surface = useFriendsDialog((s) => s.surface);
  const hosts = useFriendHosts();
  useShareOffers(hosts);
  const local = useAtomValue(localEnvironmentIdAtom);
  if (!surface || hydrationStatus === "pending") return null;
  if (!friendsEnabled) {
    if (surface.type !== "join" || !surface.invite) return null;
    return (
      <Dialog
        open
        onOpenChange={(open) => {
          if (!open) openFriends(null);
        }}
      >
        <DialogContent className="sm:max-w-md">
          <div className="flex min-h-0 flex-col gap-3 overflow-y-auto p-5">
            <DialogTitle>
              <T>Friends is turned off</T>
            </DialogTitle>
            <p className="text-sm text-muted-foreground">
              <T>Turn on Friends in Settings → Labs, then open the invite link again.</T>
            </p>
            <div className="flex justify-end gap-2">
              <Button variant="outline" size="sm" onClick={() => openFriends(null)}>
                <T>Cancel</T>
              </Button>
              <Button
                size="sm"
                render={<Link to="/settings/labs" hash="friends-beta" />}
                onClick={() => openFriends(null)}
              >
                <T>Open Labs</T>
              </Button>
            </div>
          </div>
        </DialogContent>
      </Dialog>
    );
  }
  const id =
    surface.type === "join" ? (surface.environmentId ?? local) : surface.thread.environmentId;
  const host = hosts.find((h) => h.environmentId === id);
  const state = host?.state;
  return (
    <Dialog
      open
      onOpenChange={(open) => {
        if (!open) openFriends(null);
      }}
    >
      <DialogContent className="sm:max-w-md">
        <div className="flex min-h-0 flex-col gap-3 overflow-y-auto p-5">
          {!host || !state || !state.allowed ? (
            <DialogTitle>
              <T>Friends is unavailable on this machine.</T>
            </DialogTitle>
          ) : surface.type === "share" ? (
            <ShareThread thread={surface.thread} title={surface.title} state={state} />
          ) : (
            <Join
              key={surface.requestId ?? id}
              environmentId={host.environmentId}
              state={state}
              label={host.label}
              invite={surface.invite}
            />
          )}
        </div>
      </DialogContent>
    </Dialog>
  );
}
