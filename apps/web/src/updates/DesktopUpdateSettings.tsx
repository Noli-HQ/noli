import { useAtomValue } from "@effect/atom-react";
import { formatRelativeTimeLabel } from "@noli/client-runtime/relative-time";
import { T, useGT, useMessages, Var } from "gt-react";

import { SettingsRow } from "../components/settings/settingsLayout";
import { Button, InlineButton } from "../components/ui/button";
import { Switch } from "../components/ui/switch";
import { useNowMinute } from "../hooks/useNowMinute";
import {
  DesktopUpdateOfferActions,
  DesktopUpdateOfferNotes,
  DesktopUpdateProgressView,
} from "./DesktopUpdateDetails";
import {
  desktopUpdatesAtom,
  getDesktopUpdatesBridge,
  resolveDesktopUpdateRecovery,
  setDesktopUpdateAutomaticChecks,
} from "./desktopUpdates";
import {
  automaticChecksSwitch,
  currentFailure,
  describeOffer,
  desktopUpdateProgress,
  desktopUpdatesErrorMessage,
  installChannelSummary,
} from "./desktopUpdates.logic";

/**
 * This app's own update, as its desktop shell reports it. It does not need this machine's server,
 * and knows more than the server says: progress, release notes and why an install failed.
 */
export function DesktopOwnUpdate() {
  const gt = useGT();
  const m = useMessages();
  const { view, local } = useAtomValue(desktopUpdatesAtom);
  // The minute tick keeps "Last checked" current while this is shown.
  const now = Date.parse(`${useNowMinute()}:00Z`);
  if (view === null) return null;
  const progress = desktopUpdateProgress(view, local);
  const offer = progress === null ? describeOffer(view) : null;
  const errors = [
    view.checkError?.message,
    // One without an offer has no other place to show.
    progress === null && offer === null ? currentFailure(view)?.message : undefined,
    // These two show in the row they are about.
    local.error === null || local.error.kind === "settings" || local.error.kind === "resolve"
      ? undefined
      : desktopUpdatesErrorMessage(local.error, m),
  ].filter((error) => error !== undefined);
  const checked =
    view.checkedMs === null
      ? null
      : formatRelativeTimeLabel(new Date(view.checkedMs).toISOString(), m, now);
  return (
    <div className="flex flex-col gap-1.5 text-xs">
      <span className="text-muted-foreground">
        {view.checking || local.checking
          ? gt`Checking for updates…`
          : progress !== null
            ? gt`Updating to Noli ${{ version: progress.version }}…`
            : offer !== null
              ? gt`Noli ${{ version: offer.offer.version }} is available.`
              : checked === null
                ? gt`Not checked yet.`
                : view.checkError === null
                  ? gt`Up to date. Last checked ${{ time: checked }}.`
                  : gt`Last checked ${{ time: checked }}.`}
      </span>
      {[...new Set(errors)].map((error) => (
        <span key={error} className="text-destructive-foreground" role="alert">
          {error}
        </span>
      ))}
      {progress === null ? null : <DesktopUpdateProgressView progress={progress} />}
      {offer === null ? null : (
        <>
          <DesktopUpdateOfferNotes card={offer} />
          <DesktopUpdateOfferActions card={offer} local={local} />
        </>
      )}
    </div>
  );
}

/** Interrupted desktop update recovery row, shown prominently wherever Noli updates appear. */
export function DesktopUpdateRecoveryRow() {
  return getDesktopUpdatesBridge() ? <DesktopUpdateRecoveryRowContent /> : null;
}

function DesktopUpdateRecoveryRowContent() {
  const gt = useGT();
  const m = useMessages();
  const state = useAtomValue(desktopUpdatesAtom);
  const { view, local } = state;
  if (view === null || !view.recovery) return null;
  const { recovery } = view;
  return (
    <SettingsRow
      title={gt`Update interrupted`}
      description={recovery.message}
      status={
        <span className="flex flex-col gap-1">
          {recovery.backupPath ? (
            <span>
              <T>
                Backup:{" "}
                <code className="break-all">
                  <Var>{recovery.backupPath}</Var>
                </code>
              </T>
            </span>
          ) : null}
          {local.error?.kind === "resolve" ? (
            <span className="text-destructive-foreground" role="alert">
              {desktopUpdatesErrorMessage(local.error, m)}
            </span>
          ) : null}
          <span>
            <InlineButton
              tone="muted"
              render={<a href={recovery.docsUrl} target="_blank" rel="noreferrer noopener" />}
            >
              <T>Recovery instructions</T>
            </InlineButton>
          </span>
        </span>
      }
      control={
        <Button
          size="sm"
          variant="outline"
          disabled={local.resolving}
          onClick={() => void resolveDesktopUpdateRecovery(recovery.attemptId)}
        >
          <T>Dismiss</T>
        </Button>
      }
    />
  );
}

/** How this app looks for and installs its updates, and one that was cut off. */
export function DesktopUpdateSettingsRows() {
  return getDesktopUpdatesBridge() ? <DesktopUpdateSettingsRowsContent /> : null;
}

function DesktopUpdateSettingsRowsContent() {
  const gt = useGT();
  const m = useMessages();
  const state = useAtomValue(desktopUpdatesAtom);
  const { view, local } = state;
  if (view === null) return null;
  const channel = installChannelSummary(view.install, m);
  const automaticChecks = automaticChecksSwitch(state);
  return (
    <>
      <DesktopUpdateRecoveryRowContent />
      <SettingsRow
        title={gt`Check for Noli updates automatically`}
        description={gt`This app looks for a new version at startup and every six hours. When off, it checks only when you ask.`}
        devicePreference
        status={
          local.error?.kind === "settings" ? (
            <span className="text-destructive-foreground" role="alert">
              {desktopUpdatesErrorMessage(local.error, m)}
            </span>
          ) : null
        }
        managed={automaticChecks.lockedReason ?? undefined}
        control={
          <Switch
            checked={automaticChecks.checked}
            disabled={automaticChecks.disabled}
            onCheckedChange={(checked) => void setDesktopUpdateAutomaticChecks(Boolean(checked))}
            aria-label={gt`Check for Noli updates automatically`}
          />
        }
      />
      <SettingsRow title={gt`Install method`} description={channel.title} status={channel.detail} />
    </>
  );
}
