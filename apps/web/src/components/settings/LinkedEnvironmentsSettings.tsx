import { useAtomValue } from "@effect/atom-react";
import { thrownErrorMessage } from "@noli/client-runtime/errors";
import type { EnvironmentId } from "@noli/contracts/baseSchemas";
import type { PeerLinkSummary } from "@noli/contracts/peerLink";
import {
  isAtomCommandInterrupted,
  atomCommandFailureMessage,
  squashAtomCommandFailure,
} from "@noli/client-runtime/state/runtime";
import { peerLinkHealth, type PeerLinkHealth } from "@noli/client-runtime/state/peerLinks";
import * as DateTime from "effect/DateTime";
import { offersMeshLinks } from "@noli/client-runtime/link-request";
import { getMessages, msg, T, useGT, useMessages, plural, part } from "gt-react";
import { useState } from "react";
import { textDirection } from "../../textDirection";

import { requestConfirmDialog } from "~/confirmDialog";
import { useEnvironment } from "~/state/environments";
import { useEnvironmentQuery } from "~/state/query";
import { peerLinkEnvironment } from "~/state/peerLinks";
import { useAtomCommand } from "~/state/use-atom-command";
import { accessConfig } from "../auth/ConnectAgentSurface";
import { ConnectionStatusDot } from "../ConnectionStatusDot";
import { LinkMachineDialog, type LinkMachineChoice } from "./LinkMachineDialog";
import { Button } from "../ui/button";
import { stackedThreadToast, toastManager } from "../ui/toast";
import { ITEM_ROW_CLASSNAME, ITEM_ROW_INNER_CLASSNAME } from "./itemRows";
import { SettingsRow, SettingsSection } from "./settingsLayout";
import { useLiveRefresh } from "../../hooks/useLiveRefresh";
import { useNowMinute } from "../../hooks/useNowMinute";

// Console log labels for the atom commands.
const UNLINK_COMMAND_LABEL = "unlink environment";
const LINK_COMMAND_LABEL = "link environment";

const failureToast = (title: string, description: string, fullDescription?: boolean) =>
  toastManager.add(
    stackedThreadToast({
      type: "error",
      title,
      description,
      ...(fullDescription ? { data: { fullDescription } } : {}),
    }),
  );

/**
 * Lazy agent links section mounted inside a machine's drill-in detail view. Only queries
 * `peerLinkEnvironment.list` while that machine's detail view is open (zero eager page-open probes).
 */
export function MachineAgentLinks({
  environmentId,
  machineLabel,
  isSearchTarget = false,
}: {
  readonly environmentId: EnvironmentId;
  readonly machineLabel: string;
  readonly isSearchTarget?: boolean;
}) {
  const gt = useGT();
  const links = useEnvironmentQuery(
    peerLinkEnvironment.list({ environmentId, input: {} }),
    useMessages(),
  );
  useLiveRefresh(
    () => {
      if (!links.isPending) links.refresh();
    },
    {
      key: `linked-environments:${environmentId}`,
      intervalMs: null,
      refreshOnShow: true,
    },
  );
  return (
    <SettingsSection
      {...(isSearchTarget ? { id: "linked-environments" } : {})}
      title={gt`Agent links`}
      headerAction={<LinkMachineButton environmentId={environmentId} />}
    >
      {links.error ? (
        <SettingsRow title={gt`Could not load linked machines`} description={links.error} />
      ) : !links.data ? (
        <SettingsRow title={gt`Loading linked machines…`} role="status" />
      ) : links.data.links.length === 0 ? (
        <SettingsRow
          title={gt`No linked machines`}
          description={gt`Agents on ${{ machine: machineLabel }} have no linked machines yet.`}
        />
      ) : (
        links.data.links.map((link) => (
          <LinkedEnvironmentRow
            key={link.environmentId}
            environmentId={environmentId}
            link={link}
          />
        ))
      )}
    </SettingsSection>
  );
}

/** Links a paired server over Noli Mesh, with no agent asking. Never relinks a live link. */
function LinkMachineButton({ environmentId }: { readonly environmentId: EnvironmentId }) {
  const gt = useGT();
  const [open, setOpen] = useState(false);
  const canLink = useAtomValue(peerLinkEnvironment.link.permissionAtom(environmentId));
  const meshLinks = offersMeshLinks(useEnvironment(environmentId)?.serverConfig);
  const link = useAtomCommand(peerLinkEnvironment.link, {
    label: LINK_COMMAND_LABEL,
    reportFailure: false,
  });
  if (!canLink || !meshLinks) return null;
  const submit = async (choice: LinkMachineChoice) => {
    if (choice.type !== "link") return null;
    const [url, ...alternateUrls] = choice.machine.urls;
    if (url === undefined) return gt`That machine is not paired over Noli Mesh.`;
    const result = await link({
      environmentId,
      input: {
        url,
        ...(alternateUrls.length === 0 ? {} : { alternateUrls }),
        access: choice.access,
        expectedEnvironmentId: choice.machine.environmentId,
        expectedLabel: choice.machine.label,
      },
    });
    if (result._tag === "Success" || isAtomCommandInterrupted(result)) return null;
    const m = await getMessages();
    return (
      thrownErrorMessage(squashAtomCommandFailure(result), m)?.trim() ||
      m(msg("Could not link the machine. Try again."))
    );
  };
  return (
    <>
      <Button size="xs" variant="outline" onClick={() => setOpen(true)}>
        <T>Link a machine</T>
      </Button>
      <LinkMachineDialog
        environmentId={environmentId}
        open={open}
        onOpenChange={setOpen}
        initialAccess="approval-required"
        offerExisting={false}
        submit={submit}
      />
    </>
  );
}

function LinkedEnvironmentRow({
  environmentId,
  link,
}: {
  readonly environmentId: EnvironmentId;
  readonly link: PeerLinkSummary;
}) {
  const gt = useGT();
  const m = useMessages();
  const nowMinute = useNowMinute();
  const health = peerLinkHealth(link, DateTime.makeUnsafe(nowMinute));
  const canUnlink = useAtomValue(peerLinkEnvironment.unlink.permissionAtom(environmentId));
  const { busy, forget } = useForgetPeerLink(environmentId, link);
  const status = peerLinkStatusText(health, gt);
  return (
    <div className={ITEM_ROW_CLASSNAME}>
      <div className={ITEM_ROW_INNER_CLASSNAME}>
        <div className="min-w-0 flex-1 space-y-1">
          <div className="flex min-h-5 items-center gap-1.5">
            <ConnectionStatusDot
              tooltipText={status}
              dotClassName={
                health.kind === "reachable"
                  ? health.expiresInDays === null
                    ? "bg-success"
                    : "bg-warning"
                  : health.kind === "expired" || health.kind === "failing"
                    ? "bg-destructive"
                    : "bg-muted-foreground/30"
              }
              pingClassName={null}
            />
            <h3 className="text-sm font-medium text-foreground" dir={textDirection(link.label)}>
              {link.label}
            </h3>
          </div>
          <div className="flex flex-wrap items-center gap-x-3 gap-y-0.5 text-xs text-muted-foreground">
            <span>{m(accessConfig[link.access].label)}</span>
            <span>{status}</span>
          </div>
        </div>
        {canUnlink ? (
          <div className="flex w-full shrink-0 items-center gap-2 sm:w-auto sm:justify-end">
            <Button
              size="xs"
              variant="destructive-outline"
              disabled={busy}
              onClick={() => void forget()}
            >
              {busy ? gt`Forgetting…` : gt`Forget`}
            </Button>
          </div>
        ) : null}
      </div>
    </div>
  );
}

export function peerLinkStatusText(health: PeerLinkHealth, gt: ReturnType<typeof useGT>): string {
  return health.kind === "expired"
    ? gt`Expired`
    : health.kind === "unreachable"
      ? (health.detail ?? gt`Not answering right now.`)
      : health.kind === "failing"
        ? health.detail
        : health.expiresInDays !== null
          ? gt`${plural(
              { days: health.expiresInDays },
              {
                one: part`Expires in ${{ days: health.expiresInDays }} day`,
                other: part`Expires in ${{ days: health.expiresInDays }} days`,
              },
            )}`
          : gt`Reachable`;
}

/** Forgets `link` from `environmentId` after the user confirms. */
export function useForgetPeerLink(environmentId: EnvironmentId, link: PeerLinkSummary) {
  const gt = useGT();
  const unlink = useAtomCommand(peerLinkEnvironment.unlink, { label: UNLINK_COMMAND_LABEL });
  const [busy, setBusy] = useState(false);
  const forget = async () => {
    const confirmed = await (requestConfirmDialog(
      gt`Forget ${{ label: link.label }}? Agents here stop working there, and their session on ${{ label: link.label }} ends too if it answers.`,
      { variant: "destructive" },
    ) ?? Promise.resolve(false));
    if (!confirmed) return;
    setBusy(true);
    const result = await unlink({ environmentId, input: { environmentId: link.environmentId } });
    setBusy(false);
    if (result._tag === "Success") {
      if (result.value.removed && result.value.endedThere !== true) {
        toastManager.add({
          type: "warning",
          title: gt`${{ label: link.label }} did not answer`,
          description: gt`Revoke "Noli · …" in ${{ label: link.label }}'s Sharing & access to end the session there too.`,
        });
      }
    } else if (!isAtomCommandInterrupted(result)) {
      failureToast(
        gt`Could not forget the link`,
        atomCommandFailureMessage(result, await getMessages()),
      );
    }
  };
  return { busy, forget };
}
