import type { MeshCommand, MeshStatus } from "@noli/contracts/mesh";
import { isSafeMeshAuthUrl, normalizeMeshControlUrl } from "@noli/shared/meshControlUrl";
import * as Redacted from "effect/Redacted";
import { useGT } from "gt-react";
import { ServerIcon } from "lucide-react";
import { type ReactNode, useId, useState } from "react";

import { TailscaleIcon } from "~/components/Icons";
import { controlServerHost } from "~/components/settings/EnvironmentsModel.logic";
import { Button } from "~/components/ui/button";
import { Input } from "~/components/ui/input";
import { cn } from "~/lib/utils";
import { ensureLocalApi } from "~/localApi";

function RemoteAccessRow({
  title,
  description,
  status,
  control,
}: {
  readonly title: ReactNode;
  readonly description?: ReactNode;
  readonly status?: ReactNode;
  readonly control?: ReactNode;
}) {
  return (
    <div className="flex flex-wrap items-center justify-between gap-3 border-t border-border/50 px-3 py-3 sm:px-4">
      <div className="min-w-0 flex-1 space-y-0.5">
        <h3 className="text-sm font-medium text-foreground">{title}</h3>
        {description ? <p className="text-xs text-muted-foreground">{description}</p> : null}
        {status ? <div className="text-xs">{status}</div> : null}
      </div>
      {control ? <div className="shrink-0">{control}</div> : null}
    </div>
  );
}

/**
 * Shared Tailscale / Headscale control-server picker and authentication form. Renders inner
 * content only so Settings → Noli Mesh wraps it in `<SettingsSection>` and First Run wraps it
 * in a bordered card without pulling router or SettingsScopeContext into onboarding.
 */
export function MeshRemoteAccessPanel({
  status,
  disabled,
  onRunCommand,
}: {
  readonly status: MeshStatus;
  readonly disabled: boolean;
  readonly onRunCommand: (command: MeshCommand, onSuccess?: () => void) => Promise<void>;
}) {
  const gt = useGT();
  const tailscale = status.tailscale;
  const controlUrlId = useId();
  const authKeyId = useId();
  const [controlDraft, setControlDraft] = useState<{
    readonly value: string;
    readonly forControlUrl: string;
  } | null>(null);
  const [controlError, setControlError] = useState<string | null>(null);
  const [authKeyDraft, setAuthKeyDraft] = useState<{
    readonly value: string;
    readonly forControlUrl: string;
  } | null>(null);
  const [authKeyError, setAuthKeyError] = useState<string | null>(null);

  const savedControlUrl = tailscale?.controlUrl ?? "";
  const host = controlServerHost(savedControlUrl);
  const savedProvider: "tailscale" | "headscale" = host !== null ? "headscale" : "tailscale";
  const [pickedProvider, setPickedProvider] = useState<{
    readonly provider: "tailscale" | "headscale";
    readonly forSaved: "tailscale" | "headscale";
  } | null>(null);
  const activeProvider =
    pickedProvider !== null && pickedProvider.forSaved === savedProvider
      ? pickedProvider.provider
      : savedProvider;

  const activeControlDraft =
    controlDraft !== null && controlDraft.forControlUrl === savedControlUrl
      ? controlDraft.value
      : null;
  const shownControlUrl = activeControlDraft ?? savedControlUrl;
  const canonicalControlDraft =
    activeControlDraft === null ? null : normalizeMeshControlUrl(activeControlDraft.trim());
  const hasUnsavedHeadscaleUrl =
    savedProvider === "headscale" &&
    activeControlDraft !== null &&
    (canonicalControlDraft === null || canonicalControlDraft !== savedControlUrl);
  const activeAuthKeyDraft =
    authKeyDraft !== null && authKeyDraft.forControlUrl === savedControlUrl
      ? authKeyDraft.value
      : "";
  const rawAuthUrl = tailscale?.authUrl ?? status.authUrl;
  const safeAuthUrl =
    rawAuthUrl && isSafeMeshAuthUrl(rawAuthUrl, savedControlUrl) ? rawAuthUrl : null;
  const remoteLabel = host ?? "Tailscale";

  if (tailscale === undefined) return null;

  const selectProvider = (provider: "tailscale" | "headscale") => {
    setPickedProvider({ provider, forSaved: savedProvider });
    if (controlDraft !== null && controlDraft.forControlUrl !== savedControlUrl) {
      setControlDraft(null);
    }
    setControlError(null);
    setAuthKeyError(null);
  };

  const switchToTailscale = () => {
    setControlError(null);
    setAuthKeyError(null);
    void onRunCommand({ _tag: "setControlServer", controlUrl: "" }, () => {
      setControlDraft(null);
      setAuthKeyDraft(null);
    });
  };

  const saveHeadscaleServer = () => {
    const trimmed = shownControlUrl.trim();
    if (!trimmed) {
      setControlError(gt`Enter your Headscale server URL.`);
      return;
    }
    const canonical = normalizeMeshControlUrl(trimmed);
    if (canonical === null || canonical === "") {
      setControlError(gt`Enter a valid HTTPS Headscale server URL.`);
      return;
    }
    setControlError(null);
    setAuthKeyError(null);
    void onRunCommand({ _tag: "setControlServer", controlUrl: canonical }, () => {
      setAuthKeyDraft(null);
      if (canonical === savedControlUrl) setControlDraft(null);
    });
  };

  const connectWithAuthKey = () => {
    if (hasUnsavedHeadscaleUrl) return;
    const trimmed = activeAuthKeyDraft.trim();
    if (!trimmed) {
      setAuthKeyError(gt`Enter a pre-auth key.`);
      return;
    }
    if (trimmed.startsWith("tskey-client-")) {
      setAuthKeyError(gt`OAuth client secrets are not supported here. Use a pre-auth key.`);
      return;
    }
    setAuthKeyError(null);
    void onRunCommand({ _tag: "enableWithAuthKey", authKey: Redacted.make(trimmed) }, () => {
      setAuthKeyDraft(null);
    });
  };

  const connectionStateLabel =
    tailscale.state === "online"
      ? gt`Connected`
      : tailscale.state === "needs_login"
        ? safeAuthUrl === null
          ? gt`Waiting for the ${{ remote: remoteLabel }} sign-in link…`
          : gt`Sign in required`
        : tailscale.state === "needs_approval"
          ? gt`Waiting for network administrator approval.`
          : tailscale.state === "starting"
            ? gt`Starting`
            : gt`Not connected`;

  const cardStatusBadge = (provider: "tailscale" | "headscale") => {
    if (savedProvider !== provider) return null;
    if (tailscale.state === "online") {
      return (
        <span className="shrink-0 font-chrome text-xs text-success-foreground">{gt`Connected`}</span>
      );
    }
    if (tailscale.state === "needs_login") {
      return (
        <span className="shrink-0 font-chrome text-xs text-(--instrument-warn)">{gt`Sign in`}</span>
      );
    }
    if (tailscale.state === "needs_approval") {
      return (
        <span className="shrink-0 font-chrome text-xs text-(--instrument-warn)">{gt`Pending`}</span>
      );
    }
    if (tailscale.state === "starting") {
      return (
        <span className="shrink-0 font-chrome text-xs text-muted-foreground">{gt`Starting`}</span>
      );
    }
    return null;
  };

  const signInControl = (controlDisabled: boolean) => {
    if (tailscale.state === "needs_login") {
      return (
        <Button
          size="sm"
          variant="outline"
          disabled={disabled || controlDisabled || safeAuthUrl === null}
          onClick={() => {
            if (safeAuthUrl !== null) void ensureLocalApi().shell.openExternal(safeAuthUrl);
          }}
        >
          {gt`Sign in`}
        </Button>
      );
    }
    if (tailscale.state === "disabled" || tailscale.state === "error") {
      return (
        <Button
          size="sm"
          variant="outline"
          disabled={disabled || controlDisabled}
          onClick={() => void onRunCommand({ _tag: "signInTailscale" })}
        >
          {gt`Sign in`}
        </Button>
      );
    }
    return null;
  };

  const authKeyForm = (formDisabled: boolean) =>
    tailscale.state !== "online" && tailscale.state !== "needs_approval" ? (
      <div className="space-y-1.5 border-t border-border/50 px-3 py-3 sm:px-4">
        <label htmlFor={authKeyId} className="block text-xs font-medium text-foreground">
          {gt`Pre-auth key`}
        </label>
        <div className="flex flex-wrap items-center gap-2">
          <Input
            id={authKeyId}
            type="password"
            dir="ltr"
            autoComplete="off"
            className="max-w-md"
            placeholder="tskey-auth-…"
            value={activeAuthKeyDraft}
            disabled={disabled || formDisabled}
            onChange={(event) => {
              setAuthKeyDraft({ value: event.target.value, forControlUrl: savedControlUrl });
              setAuthKeyError(null);
            }}
          />
          <Button
            size="sm"
            variant="outline"
            disabled={disabled || formDisabled || activeAuthKeyDraft.trim().length === 0}
            onClick={connectWithAuthKey}
          >
            {gt`Connect with key`}
          </Button>
        </div>
        {authKeyError ? (
          <p role="alert" className="text-xs text-destructive">
            {authKeyError}
          </p>
        ) : null}
      </div>
    ) : null;

  return (
    <>
      <div className="grid grid-cols-1 gap-2 px-3 py-3 sm:grid-cols-2 sm:px-4">
        <button
          type="button"
          aria-pressed={activeProvider === "tailscale"}
          disabled={disabled}
          onClick={() => selectProvider("tailscale")}
          className={cn(
            "flex items-center gap-3 rounded-xl border px-3 py-2.5 text-left transition-colors focus-visible:outline-2 focus-visible:outline-dotted focus-visible:-outline-offset-2 focus-visible:outline-(--instrument-focus) disabled:pointer-events-none disabled:opacity-60",
            activeProvider === "tailscale"
              ? "border-(--instrument-lit) bg-(--instrument-lit)/8"
              : "border-border bg-background hover:bg-muted/40",
          )}
        >
          <TailscaleIcon className="size-5 shrink-0 text-foreground" />
          <span className="min-w-0 flex-1">
            <span className="block text-sm font-medium text-foreground">Tailscale</span>
            <span className="block truncate text-xs text-muted-foreground">tailscale.com</span>
          </span>
          {cardStatusBadge("tailscale")}
        </button>

        <button
          type="button"
          aria-pressed={activeProvider === "headscale"}
          disabled={disabled}
          onClick={() => selectProvider("headscale")}
          className={cn(
            "flex items-center gap-3 rounded-xl border px-3 py-2.5 text-left transition-colors focus-visible:outline-2 focus-visible:outline-dotted focus-visible:-outline-offset-2 focus-visible:outline-(--instrument-focus) disabled:pointer-events-none disabled:opacity-60",
            activeProvider === "headscale"
              ? "border-(--instrument-lit) bg-(--instrument-lit)/8"
              : "border-border bg-background hover:bg-muted/40",
          )}
        >
          <ServerIcon className="size-5 shrink-0 text-foreground" aria-hidden />
          <span className="min-w-0 flex-1">
            <span className="block text-sm font-medium text-foreground">{gt`Headscale`}</span>
            <span className="block truncate text-xs text-muted-foreground" dir="ltr">
              {host ?? gt`Self-hosted control server`}
            </span>
          </span>
          {cardStatusBadge("headscale")}
        </button>
      </div>

      {activeProvider === "tailscale" ? (
        savedProvider === "tailscale" ? (
          <>
            <RemoteAccessRow
              title="Tailscale"
              description={connectionStateLabel}
              status={
                tailscale.error ? (
                  <span role="alert" className="block text-destructive">
                    {tailscale.error}
                  </span>
                ) : null
              }
              control={signInControl(false)}
            />
            {authKeyForm(false)}
          </>
        ) : (
          <RemoteAccessRow
            title={gt`Switch to Tailscale`}
            description={gt`Currently using Headscale (${{ host: host ?? "" }}). Switching disconnects Headscale so you can sign in with Tailscale.`}
            control={
              <Button size="sm" variant="outline" disabled={disabled} onClick={switchToTailscale}>
                {gt`Use Tailscale`}
              </Button>
            }
          />
        )
      ) : (
        <>
          <div className="space-y-1.5 border-t border-border/50 px-3 py-3 sm:px-4">
            <label htmlFor={controlUrlId} className="block text-xs font-medium text-foreground">
              {gt`Headscale server URL`}
            </label>
            {savedProvider === "tailscale" ? (
              <p className="text-xs text-muted-foreground">
                {tailscale.state === "online"
                  ? gt`Saving disconnects Tailscale so you can sign in or connect with a pre-auth key on Headscale.`
                  : gt`Save your Headscale server URL to sign in or connect with a pre-auth key.`}
              </p>
            ) : null}
            <div className="flex flex-wrap items-center gap-2">
              <Input
                id={controlUrlId}
                dir="ltr"
                className="max-w-md"
                placeholder="https://headscale.example.com"
                value={shownControlUrl}
                disabled={disabled}
                onChange={(event) => {
                  setControlDraft({
                    value: event.target.value,
                    forControlUrl: savedControlUrl,
                  });
                  setControlError(null);
                }}
              />
              <Button size="sm" variant="outline" disabled={disabled} onClick={saveHeadscaleServer}>
                {gt`Save server`}
              </Button>
            </div>
            {controlError ? (
              <p role="alert" className="text-xs text-destructive">
                {controlError}
              </p>
            ) : null}
          </div>

          {savedProvider === "headscale" ? (
            <>
              <RemoteAccessRow
                title={host ?? gt`Headscale`}
                description={
                  hasUnsavedHeadscaleUrl
                    ? gt`Save the new Headscale server URL before signing in.`
                    : connectionStateLabel
                }
                status={
                  tailscale.error ? (
                    <span role="alert" className="block text-destructive">
                      {tailscale.error}
                    </span>
                  ) : null
                }
                control={signInControl(hasUnsavedHeadscaleUrl)}
              />
              {authKeyForm(hasUnsavedHeadscaleUrl)}
            </>
          ) : null}
        </>
      )}
    </>
  );
}
