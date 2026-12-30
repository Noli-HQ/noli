import { RegistryContext, useAtomValue } from "@effect/atom-react";
import { AuthAccessWriteScope } from "@noli/contracts/auth";
import type { EnvironmentId } from "@noli/contracts/baseSchemas";
import {
  type MeshCommand,
  type MeshController,
  type MeshPairedServer,
  type MeshStatus,
  MeshControllerRole,
  isMeshPairingHintInstanceId,
  meshControllerOffersFleetSync,
} from "@noli/contracts/mesh";
import { isSafeMeshAuthUrl, normalizeMeshControlUrl } from "@noli/shared/meshControlUrl";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";
import { T, useGT } from "gt-react";
import {
  BanIcon,
  ChevronDownIcon,
  ChevronRightIcon,
  GlobeIcon,
  LogOutIcon,
  ServerIcon,
  WifiIcon,
} from "lucide-react";
import { type ReactNode, useContext, useId, useState } from "react";

import { ensureLocalApi } from "~/localApi";
import {
  MeshControllerDeviceIcon,
  MeshControllerPresenceText,
  MeshServerMachineIcon,
  MeshServerPresenceText,
} from "~/mesh/MeshPresenceText";
import { useMeshPresence, useMeshServerEnvironments } from "~/mesh/presence";
import { meshControllerPresence } from "~/mesh/presence.logic";
import { MeshPairingHintRow } from "~/mesh/MeshPairingHint";
import { meshStatusAtomFor } from "~/mesh/state";
import {
  MeshPairingRequests,
  MeshPeerRows,
  useDescribeMeshState,
  useMeshCommand,
} from "~/mesh/MeshPairingRows";
import { checkForServerUpdates, meshRequestUpdate, meshServerUpdatesAtom } from "~/mesh/updates";
import { usePrimaryEnvironmentId } from "~/state/environments";
import { useEnvironmentScope } from "~/state/session";
import {
  checkForDesktopUpdate,
  desktopUpdatesAtom,
  getDesktopUpdatesBridge,
  installDesktopUpdate,
} from "~/updates/desktopUpdates";
import {
  canCheckForDesktopUpdate,
  canInstallDesktopUpdate,
  describeOffer,
} from "~/updates/desktopUpdates.logic";
import { DesktopUpdateSettingsRows } from "~/updates/DesktopUpdateSettings";
import { Button } from "../ui/button";
import { Input } from "../ui/input";
import { Select, SelectItem, SelectPopup, SelectTrigger, SelectValue } from "../ui/select";
import { Switch } from "../ui/switch";
import {
  MeshServerUpdateText,
  meshUpdateChecking,
  meshUpdateOffered,
  OwnUpdate,
  updateFailureKey,
  useMeshServerUpdate,
} from "./MeshServerUpdate";
import { FleetConflictRows, FleetPeerSync } from "./FleetSync";
import { useFleetView } from "./FleetScopeMarker";
import { MeshMap } from "./MeshMap";
import { SettingsRow, SettingsSection } from "./settingsLayout";
import { useSearchableSetting } from "./settingsSearch";

function PairedServerRow({
  status,
  server,
  update,
  control,
  controller,
}: {
  readonly status: MeshStatus;
  readonly server: MeshPairedServer;
  readonly update?: ReactNode;
  readonly control: ReactNode;
  /** The same machine paired the other way: it also uses this one. Shown in this one row. */
  readonly controller?: ReactNode;
}) {
  const presence = useMeshPresence();
  const environment = useMeshServerEnvironments().get(server.instanceId);
  return (
    <SettingsRow
      title={
        <span className="inline-flex min-w-0 items-center gap-1.5">
          <MeshServerMachineIcon environment={environment} />
          {server.name}
        </span>
      }
      description={
        <>
          <MeshServerPresenceText
            status={status}
            presence={presence}
            instanceId={server.instanceId}
            environment={environment}
          />
          {controller}
        </>
      }
      status={
        <>
          {update}
          <FleetPeerSync transport={`server.${server.instanceId}`} />
        </>
      }
      control={control}
    />
  );
}

interface ReverseControl {
  /** What the machine may do here, as a line under its name. */
  readonly description: ReactNode;
  /** Its access choice and Revoke, beside Forget. */
  readonly controls: ReactNode;
}

/**
 * Paired servers, below a row that looks for a newer Noli on every machine this session may
 * update, with Update for each that has one. That row needs no Mesh: without a status it is about
 * this machine alone.
 */
function PairedServers({
  status,
  forget,
  reverseOf,
}: {
  readonly status: MeshStatus | null;
  readonly forget: (server: MeshPairedServer) => ReactNode;
  readonly reverseOf: (server: MeshPairedServer) => ReverseControl | null;
}) {
  const environmentId = usePrimaryEnvironmentId();
  const mayUpdatePaired = useAtomValue(meshRequestUpdate.permissionAtom(environmentId));
  const mayUpdateThis = useAtomValue(meshRequestUpdate.permissionAtom(environmentId, {}));
  // The desktop app looks after its own update; its server would only pass the request on.
  const desktop = getDesktopUpdatesBridge() !== undefined;
  const machines = [
    ...(mayUpdateThis && !desktop ? [null] : []),
    ...(mayUpdatePaired ? (status?.servers.map((server) => server.instanceId) ?? []) : []),
  ];
  if (environmentId === null || machines.length === 0) {
    return (
      <>
        <DesktopAloneUpdates shownAbove={status !== null} />
        {status?.servers.map((server) => {
          const reverse = reverseOf(server);
          return (
            <PairedServerRow
              key={server.instanceId}
              status={status}
              server={server}
              controller={reverse?.description}
              control={
                <div className="flex flex-wrap items-start justify-end gap-2">
                  {reverse?.controls}
                  {forget(server)}
                </div>
              }
            />
          );
        })}
      </>
    );
  }
  return (
    <UpdatablePairedServers
      environmentId={environmentId}
      machines={machines}
      status={status}
      forget={forget}
      reverseOf={reverseOf}
    />
  );
}

/** The desktop app updates itself whatever its server is up to, or lets this session do. */
function DesktopAloneUpdates(props: { readonly shownAbove: boolean }) {
  return getDesktopUpdatesBridge() ? <DesktopAloneUpdatesContent {...props} /> : null;
}

function DesktopAloneUpdatesContent({ shownAbove }: { readonly shownAbove: boolean }) {
  const gt = useGT();
  const setting = useSearchableSetting();
  const state = useAtomValue(desktopUpdatesAtom);
  return (
    <>
      <SettingsRow
        {...setting("noli-updates")}
        description={gt`Look for a newer Noli. Nothing installs until you choose it.`}
        status={shownAbove ? null : <OwnUpdate />}
        control={
          <Button
            size="sm"
            variant="outline"
            disabled={!canCheckForDesktopUpdate(state)}
            onClick={() => void checkForDesktopUpdate()}
          >
            {gt`Check for updates`}
          </Button>
        }
      />
      <DesktopUpdateSettingsRows />
    </>
  );
}

function UpdatablePairedServers({
  environmentId,
  machines,
  status,
  forget,
  reverseOf,
}: {
  readonly environmentId: EnvironmentId;
  /** The servers this session may update; `null` is this machine. */
  readonly machines: ReadonlyArray<string | null>;
  readonly status: MeshStatus | null;
  readonly forget: (server: MeshPairedServer) => ReactNode;
  readonly reverseOf: (server: MeshPairedServer) => ReverseControl | null;
}) {
  const gt = useGT();
  const setting = useSearchableSetting();
  const registry = useContext(RegistryContext);
  const updates = useAtomValue(meshServerUpdatesAtom(environmentId, machines));
  const { start, pending, failures } = useMeshServerUpdate(environmentId);
  const app = useAtomValue(desktopUpdatesAtom);
  const checking =
    app.local.checking ||
    app.view?.checking === true ||
    updates.some(({ result, asked }) => meshUpdateChecking(result, asked));
  const offered = updates.filter(({ result }) => meshUpdateOffered(result));
  const card = app.view === null ? null : describeOffer(app.view);
  // One that asks for a password, or cannot be retried, is for its own button alone.
  const ownOffer =
    card !== null &&
    card.action !== null &&
    card.note === null &&
    canInstallDesktopUpdate(app, card.offer.id)
      ? card.offer.id
      : null;
  const updateAll = async () => {
    await start(offered.map(({ instanceId }) => instanceId));
    // Last, since it closes this window.
    if (ownOffer !== null) await installDesktopUpdate(ownOffer);
  };
  const ownFailure = failures[updateFailureKey(null)];
  return (
    <>
      <SettingsRow
        {...setting("noli-updates")}
        description={
          machines.some((machine) => machine !== null) &&
          (machines.includes(null) || getDesktopUpdatesBridge() !== undefined)
            ? gt`Look for a newer Noli on this machine and every paired one. Nothing installs until you choose it.`
            : gt`Look for a newer Noli. Nothing installs until you choose it.`
        }
        status={
          <>
            {status === null ? <OwnUpdate /> : null}
            {ownFailure === undefined ? null : (
              <span role="alert" className="block text-destructive">
                {ownFailure}
              </span>
            )}
          </>
        }
        control={
          <div className="flex flex-wrap justify-end gap-2">
            <Button
              size="sm"
              variant="outline"
              disabled={checking}
              onClick={() => {
                void checkForDesktopUpdate();
                checkForServerUpdates(registry, environmentId, machines);
              }}
            >
              {gt`Check for updates`}
            </Button>
            {/* Without a status this machine's own Update stands in this row. */}
            {offered.length + (ownOffer === null ? 0 : 1) > (status === null ? 1 : 0) ? (
              <Button
                size="sm"
                disabled={pending || app.local.pending !== null}
                onClick={() => void updateAll()}
              >
                {gt`Update all`}
              </Button>
            ) : null}
          </div>
        }
      />
      <DesktopUpdateSettingsRows />
      {status?.servers.map((server) => {
        const update = updates.find((entry) => entry.instanceId === server.instanceId);
        const failure = failures[server.instanceId];
        const reverse = reverseOf(server);
        return (
          <PairedServerRow
            key={server.instanceId}
            status={status}
            server={server}
            controller={reverse?.description}
            update={
              update === undefined && failure === undefined ? undefined : (
                <>
                  {update === undefined ? null : (
                    <MeshServerUpdateText result={update.result} asked={update.asked} />
                  )}
                  {failure === undefined ? null : (
                    <span role="alert" className="block text-destructive">
                      {failure}
                    </span>
                  )}
                </>
              )
            }
            control={
              <div className="flex flex-wrap items-start justify-end gap-2">
                {reverse?.controls}
                {update !== undefined && meshUpdateOffered(update.result) ? (
                  <Button
                    size="sm"
                    variant="outline"
                    disabled={pending}
                    onClick={() => void start([server.instanceId])}
                  >
                    {gt({ context: "verb, installs a newer version" })`Update`}
                  </Button>
                ) : null}
                {forget(server)}
              </div>
            }
          />
        );
      })}
    </>
  );
}

const isControllerRole = Schema.is(MeshControllerRole);

/**
 * What a paired device may do here, with the pairing prompt's three choices. Sharing is offered
 * only to a server this machine found on the tailnet. The choice shows at once and falls back to
 * the helper's role if the change fails.
 */
function MeshControllerAccess({
  status,
  controller,
  disabled,
}: {
  readonly status: MeshStatus;
  readonly controller: MeshController;
  readonly disabled: boolean;
}) {
  const gt = useGT();
  const { pending, failure, run } = useMeshCommand();
  const [choice, setChoice] = useState<{
    readonly from: string;
    readonly to: MeshControllerRole;
  } | null>(null);
  // Once the helper reports any other role, the choice is settled and must never come back.
  if (choice !== null && choice.from !== controller.role) setChoice(null);
  const shown =
    choice !== null && failure === null && choice.from === controller.role
      ? choice.to
      : controller.role;
  const labels: Record<MeshControllerRole, string> = {
    control_fleet_sync: gt`Full control and sharing`,
    control: gt`Full control`,
    control_no_ssh: gt`Chat only`,
  };
  const roles: ReadonlyArray<MeshControllerRole> = [
    ...(controller.role === "control_fleet_sync" ||
    meshControllerOffersFleetSync(status, controller.controllerId)
      ? (["control_fleet_sync"] as const)
      : []),
    "control",
    "control_no_ssh",
  ];
  return (
    <div className="flex flex-col items-end gap-1">
      <Select
        value={shown}
        disabled={disabled || pending}
        onValueChange={(value) => {
          if (!isControllerRole(value) || value === shown) return;
          setChoice({ from: controller.role, to: value });
          void run({
            _tag: "setControllerRole",
            controllerId: controller.controllerId,
            role: value,
          });
        }}
      >
        <SelectTrigger
          size="sm"
          className="w-full sm:w-56"
          aria-label={gt`What ${{ name: controller.name }} may do`}
        >
          <SelectValue>
            {(value: string) => (isControllerRole(value) ? labels[value] : value)}
          </SelectValue>
        </SelectTrigger>
        <SelectPopup align="end" alignItemWithTrigger={false}>
          {roles.map((role) => (
            <SelectItem hideIndicator key={role} value={role}>
              {labels[role]}
            </SelectItem>
          ))}
        </SelectPopup>
      </Select>
      {failure === null ? null : (
        <span role="alert" className="block text-destructive text-xs">
          {failure}
        </span>
      )}
    </div>
  );
}

function controlServerHost(controlUrl: string): string | null {
  if (!controlUrl) return null;
  try {
    return new URL(controlUrl).host || null;
  } catch {
    return null;
  }
}

function MeshRowIconTitle({
  icon,
  label,
}: {
  readonly icon: ReactNode;
  readonly label: ReactNode;
}) {
  return (
    <span className="inline-flex min-w-0 items-center gap-2">
      <span className="inline-flex shrink-0 text-muted-foreground" aria-hidden>
        {icon}
      </span>
      <span className="truncate">{label}</span>
    </span>
  );
}

function MeshLanSettingsRow({
  status,
  disabled,
  run,
}: {
  readonly status: MeshStatus;
  readonly disabled: boolean;
  readonly run: (command: MeshCommand, onSuccess?: () => void) => Promise<void>;
}) {
  const gt = useGT();
  const lan = status.lan;
  const [showTrusted, setShowTrusted] = useState(false);
  const desktopPlatform =
    typeof window === "undefined" ? undefined : window.desktopBridge?.getClientPlatform();

  if (lan === undefined) return null;

  const untrustedNetworks = lan.enabled
    ? lan.currentNetworks.filter((network) => !network.trusted)
    : [];

  const lanDescription = !lan.enabled
    ? gt`Off`
    : lan.state === "online"
      ? gt`Active on this network`
      : lan.state === "suspended_unrecognized"
        ? gt`Paused on this network`
        : lan.state === "starting"
          ? gt`Starting`
          : (lan.error ?? gt`Paused on this network`);

  const hasBody =
    untrustedNetworks.length > 0 ||
    lan.trustedNetworks.length > 0 ||
    (lan.enabled && desktopPlatform === "darwin") ||
    (lan.state === "online" && desktopPlatform === "win32");

  return (
    <SettingsRow
      title={<MeshRowIconTitle icon={<WifiIcon className="size-4" />} label={gt`Local network`} />}
      description={lanDescription}
      control={
        <Switch
          aria-label={gt`Local network`}
          checked={lan.enabled}
          disabled={disabled}
          onCheckedChange={(checked) =>
            void run({
              _tag: "setLanEnabled",
              enabled: checked,
              ...(checked ? { trustCurrentNetwork: true } : {}),
            })
          }
        />
      }
    >
      {hasBody ? (
        <div className="mt-3 space-y-3 pb-2">
          {untrustedNetworks.map((network) => (
            <div
              key={network.id}
              className="flex flex-wrap items-center justify-between gap-2 text-xs"
            >
              <div className="min-w-0 space-y-0.5">
                <p className="text-foreground">
                  <span dir="ltr" className="font-chrome">
                    {network.subnet}
                  </span>{" "}
                  <span className="text-muted-foreground">({network.ifaceName})</span>
                </p>
                {network.winCategory === "public" ? (
                  <p className="text-(--instrument-warn)">
                    {gt`Windows marks this network Public. Switch it to Private in Windows Settings before trusting it.`}
                  </p>
                ) : network.virtualRouter ? (
                  <p className="text-(--instrument-warn)">
                    {gt`Shared router address detected. Trust only networks you control.`}
                  </p>
                ) : null}
              </div>
              {network.winCategory === "public" ? null : (
                <Button
                  size="sm"
                  variant="outline"
                  disabled={disabled}
                  onClick={() =>
                    void run({
                      _tag: "trustNetwork",
                      networkId: network.id,
                      label: network.subnet,
                    })
                  }
                >
                  {gt`Allow on this network`}
                </Button>
              )}
            </div>
          ))}
          {lan.trustedNetworks.length > 0 ? (
            <div className="space-y-2">
              <Button
                size="xs"
                variant="ghost-muted"
                className="-ms-2"
                aria-expanded={showTrusted}
                onClick={() => setShowTrusted((open) => !open)}
              >
                {showTrusted ? (
                  <ChevronDownIcon className="size-3.5" aria-hidden />
                ) : (
                  <ChevronRightIcon className="size-3.5" aria-hidden />
                )}
                {gt`Trusted networks (${{ count: lan.trustedNetworks.length }})`}
              </Button>
              {showTrusted ? (
                <div className="space-y-2 ps-1">
                  {lan.trustedNetworks.map((network) => (
                    <div
                      key={network.id}
                      className="flex flex-wrap items-center justify-between gap-2 text-xs"
                    >
                      <span className="min-w-0 text-foreground">
                        {network.label && network.label !== network.subnet ? (
                          <>{network.label} </>
                        ) : null}
                        <span dir="ltr" className="font-chrome text-muted-foreground">
                          {network.subnet}
                        </span>
                      </span>
                      <Button
                        size="sm"
                        variant="destructive-outline"
                        disabled={disabled}
                        onClick={() => void run({ _tag: "forgetNetwork", networkId: network.id })}
                      >
                        {gt`Forget`}
                      </Button>
                    </div>
                  ))}
                </div>
              ) : null}
            </div>
          ) : null}
          {lan.enabled && desktopPlatform === "darwin" ? (
            <div>
              <Button
                size="sm"
                variant="outline"
                onClick={() => void ensureLocalApi().shell.openSystemSettings("local-network")}
              >
                {gt`Open Local Network settings`}
              </Button>
            </div>
          ) : null}
          {desktopPlatform === "win32" && lan.state === "online" ? (
            <p className="text-xs text-muted-foreground">
              {gt`If another machine cannot reach this PC over LAN, allow Noli Mesh on Private networks in Windows Defender Firewall.`}
            </p>
          ) : null}
        </div>
      ) : null}
    </SettingsRow>
  );
}

function MeshRemoteAccessRows({
  status,
  disabled,
  run,
}: {
  readonly status: MeshStatus;
  readonly disabled: boolean;
  readonly run: (command: MeshCommand, onSuccess?: () => void) => Promise<void>;
}) {
  const gt = useGT();
  const tailscale = status.tailscale;
  const controlUrlId = useId();
  const authKeyId = useId();
  const [serverEditorOpen, setServerEditorOpen] = useState(false);
  const [controlDraft, setControlDraft] = useState<string | null>(null);
  const [controlError, setControlError] = useState<string | null>(null);
  const [authKeyDraft, setAuthKeyDraft] = useState("");
  const [authKeyError, setAuthKeyError] = useState<string | null>(null);

  if (tailscale === undefined) return null;

  const host = controlServerHost(tailscale.controlUrl);
  const providerName = host ?? "Tailscale";
  const shownControlUrl = controlDraft ?? tailscale.controlUrl;
  const safeAuthUrl =
    tailscale.authUrl && isSafeMeshAuthUrl(tailscale.authUrl, tailscale.controlUrl)
      ? tailscale.authUrl
      : null;

  const saveControlServer = () => {
    const canonical = normalizeMeshControlUrl(shownControlUrl);
    if (canonical === null) {
      setControlError(gt`Enter a valid HTTPS Headscale URL, or leave blank for Tailscale.`);
      return;
    }
    setControlError(null);
    void run({ _tag: "setControlServer", controlUrl: canonical }, () => {
      setControlDraft(null);
      setServerEditorOpen(false);
    });
  };

  const connectWithAuthKey = () => {
    const trimmed = authKeyDraft.trim();
    if (!trimmed) {
      setAuthKeyError(gt`Enter a pre-auth key.`);
      return;
    }
    if (trimmed.startsWith("tskey-client-")) {
      setAuthKeyError(gt`OAuth client secrets are not supported here. Use a pre-auth key.`);
      return;
    }
    setAuthKeyError(null);
    setAuthKeyDraft("");
    void run({ _tag: "enableWithAuthKey", authKey: Redacted.make(trimmed) }, () => {
      setServerEditorOpen(false);
    });
  };

  const remoteDescription =
    tailscale.state === "online"
      ? providerName
      : tailscale.state === "needs_login"
        ? gt`Sign in required`
        : tailscale.state === "needs_approval"
          ? gt`Waiting for network administrator approval.`
          : tailscale.state === "starting"
            ? gt`Starting`
            : gt`Not connected`;

  return (
    <>
      <SettingsRow
        title={
          <MeshRowIconTitle icon={<GlobeIcon className="size-4" />} label={gt`Remote access`} />
        }
        description={remoteDescription}
        status={
          tailscale.error ? (
            <span role="alert" className="block text-destructive">
              {tailscale.error}
            </span>
          ) : null
        }
        control={
          tailscale.state === "needs_login" && safeAuthUrl !== null ? (
            <Button
              size="sm"
              variant="outline"
              onClick={() => void ensureLocalApi().shell.openExternal(safeAuthUrl)}
            >
              {gt`Sign in`}
            </Button>
          ) : tailscale.state === "disabled" || tailscale.state === "error" ? (
            <Button
              size="sm"
              variant="outline"
              disabled={disabled}
              onClick={() => void run({ _tag: "signInTailscale" })}
            >
              {gt`Sign in`}
            </Button>
          ) : null
        }
      />
      <SettingsRow
        title={
          <MeshRowIconTitle
            icon={<ServerIcon className="size-4" />}
            label={gt`Change control server`}
          />
        }
        description={providerName}
        control={
          <Button
            size="sm"
            variant="outline"
            disabled={disabled}
            aria-expanded={serverEditorOpen}
            onClick={() => {
              setServerEditorOpen((open) => !open);
              setControlError(null);
              setAuthKeyError(null);
            }}
          >
            {serverEditorOpen ? gt`Cancel` : gt`Change`}
          </Button>
        }
      >
        {serverEditorOpen ? (
          <div className="mt-3 space-y-3 pb-2">
            <div className="space-y-1.5">
              <label htmlFor={controlUrlId} className="block text-xs font-medium text-foreground">
                {gt`Control server URL`}
              </label>
              <div className="flex flex-wrap items-center gap-2">
                <Input
                  id={controlUrlId}
                  dir="ltr"
                  className="max-w-md"
                  placeholder="https://headscale.example.com"
                  value={shownControlUrl}
                  disabled={disabled}
                  onChange={(event) => {
                    setControlDraft(event.target.value);
                    setControlError(null);
                  }}
                />
                <Button size="sm" variant="outline" disabled={disabled} onClick={saveControlServer}>
                  {gt`Save server`}
                </Button>
              </div>
              {controlError ? (
                <p role="alert" className="text-xs text-destructive">
                  {controlError}
                </p>
              ) : null}
            </div>

            {tailscale.state !== "online" && tailscale.state !== "needs_approval" ? (
              <div className="space-y-1.5">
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
                    value={authKeyDraft}
                    disabled={disabled}
                    onChange={(event) => {
                      setAuthKeyDraft(event.target.value);
                      setAuthKeyError(null);
                    }}
                  />
                  <Button
                    size="sm"
                    variant="outline"
                    disabled={disabled || authKeyDraft.trim().length === 0}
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
            ) : null}
          </div>
        ) : null}
      </SettingsRow>
      {tailscale.enabled ? (
        <SettingsRow
          title={
            <MeshRowIconTitle
              icon={<LogOutIcon className="size-4" />}
              label={host ? gt`Sign out of ${{ host }}` : gt`Sign out of Tailscale`}
            />
          }
          control={
            <Button
              size="sm"
              variant="destructive-outline"
              disabled={disabled}
              onClick={() => void run({ _tag: "tailscaleSignOut" })}
            >
              {gt`Sign out`}
            </Button>
          }
        />
      ) : null}
    </>
  );
}

/**
 * Pairing is the whole of access: the two people compare the emoji, the server approves, and
 * the paired device needs no code or sign-in after that.
 */
export function MeshSettings() {
  const gt = useGT();
  const setting = useSearchableSetting();
  const primaryEnvironmentId = usePrimaryEnvironmentId();
  const status = AsyncResult.getOrElse(
    useAtomValue(meshStatusAtomFor(primaryEnvironmentId)),
    () => null,
  );
  const canManage = useEnvironmentScope(primaryEnvironmentId, AuthAccessWriteScope);
  const fleetView = useFleetView(primaryEnvironmentId);
  const presence = useMeshPresence();
  const { pending, failure, run } = useMeshCommand();
  const describeState = useDescribeMeshState();
  const disabled = pending || !canManage;
  const action = (label: string, command: MeshCommand, destructive = false) => (
    <Button
      size="sm"
      variant={destructive ? "destructive-outline" : "outline"}
      disabled={disabled}
      onClick={() => void run(command)}
    >
      {label}
    </Button>
  );

  if (status === null || !status.available) {
    return (
      <SettingsSection {...setting("connections-mesh")}>
        <SettingsRow
          title={gt`Noli Mesh`}
          description={
            status === null
              ? gt`Checking Noli Mesh…`
              : (status.error ?? gt`The Noli Mesh helper is not running on this machine.`)
          }
        />
        <PairedServers status={null} forget={() => null} reverseOf={() => null} />
      </SettingsSection>
    );
  }

  const isIpc9 = (status.ipcVersion ?? 8) >= 9;
  const controlUrl = status.tailscale?.controlUrl ?? "";
  const remoteHost = controlServerHost(controlUrl);
  const rawAuthUrl = isIpc9 ? (status.tailscale?.authUrl ?? status.authUrl) : status.authUrl;
  const safeAuthUrl =
    rawAuthUrl !== null && isSafeMeshAuthUrl(rawAuthUrl, controlUrl) ? rawAuthUrl : null;
  const needsLogin = isIpc9
    ? status.tailscale?.state === "needs_login"
    : status.state === "needs_login";
  const lanOnline = isIpc9 && status.lan?.state === "online";
  const tailscaleOnline = isIpc9 && status.tailscale?.state === "online";
  const discoverCommand: MeshCommand =
    isIpc9 && !tailscaleOnline && lanOnline ? { _tag: "discoverLan" } : { _tag: "discover" };

  const deviceStatusTitle =
    status.state === "online"
      ? gt`Online`
      : status.state === "starting"
        ? gt`Starting`
        : needsLogin
          ? gt`Sign in required`
          : status.state === "disabled"
            ? gt`Off`
            : status.state === "suspended_unrecognized"
              ? gt`Paused on this network`
              : gt`Error`;

  const transportSummary =
    lanOnline && tailscaleOnline
      ? remoteHost
        ? gt`Connected on this network and through ${{ host: remoteHost }}.`
        : gt`Connected on this network and through Tailscale.`
      : lanOnline
        ? gt`Connected on this network.`
        : tailscaleOnline
          ? remoteHost
            ? gt`Connected through ${{ host: remoteHost }}.`
            : gt`Connected through Tailscale.`
          : null;

  return (
    <SettingsSection
      {...setting("connections-mesh")}
      description={gt`The only way this app reaches another machine. Nothing is reachable until you pair.`}
    >
      <SettingsRow
        title={isIpc9 ? deviceStatusTitle : gt`This machine`}
        description={
          isIpc9
            ? status.error && status.state === "error"
              ? status.error
              : status.name
            : describeState(status)
        }
        status={
          <>
            {failure ? (
              <span role="alert" className="block text-destructive">
                {failure}
              </span>
            ) : null}
            <OwnUpdate />
          </>
        }
        control={
          <div className="flex flex-wrap justify-end gap-2">
            {!isIpc9 && needsLogin && safeAuthUrl !== null ? (
              <Button
                size="sm"
                onClick={() => void ensureLocalApi().shell.openExternal(safeAuthUrl)}
              >
                <T>Sign in</T>
              </Button>
            ) : null}
            {status.state === "online" ? action(gt`Find machines`, discoverCommand) : null}
            {!isIpc9 && status.enabled
              ? action(gt`Turn off`, { _tag: "disconnect" })
              : !status.enabled
                ? action(gt`Turn on`, { _tag: "connect" })
                : null}
          </div>
        }
      />
      {isIpc9 ? (
        <>
          <MeshLanSettingsRow status={status} disabled={disabled} run={run} />
          <MeshRemoteAccessRows status={status} disabled={disabled} run={run} />
          {status.enabled ? (
            <SettingsRow
              title={
                <MeshRowIconTitle
                  icon={<BanIcon className="size-4" />}
                  label={gt`Turn off Noli Mesh`}
                />
              }
              description={gt`Every machine disconnects until you turn it on again.`}
              control={action(gt`Turn off`, { _tag: "disconnect" }, true)}
            />
          ) : null}
          {transportSummary ? (
            <p className="px-3 py-2.5 text-xs text-muted-foreground sm:px-4">{transportSummary}</p>
          ) : null}
        </>
      ) : null}
      {status.state === "online" && isMeshPairingHintInstanceId(status.instanceId) && canManage ? (
        <MeshPairingHintRow
          key={status.instanceId}
          instanceId={status.instanceId}
          ipc9={isIpc9}
          lanOnline={lanOnline}
          pairingWindowUntilMs={status.lan?.pairingWindowUntilMs ?? null}
          row={SettingsRow}
        />
      ) : null}
      {status.servers.length + status.controllers.length === 0 ? null : (
        <SettingsRow
          title={gt`Mesh map`}
          description={gt`What this machine sees: who can use whom, and how each kind of sharing flows.`}
        >
          <div className="pb-2">
            <MeshMap status={status} view={fleetView} presence={presence} />
          </div>
        </SettingsRow>
      )}
      <MeshPairingRequests
        status={status}
        action={action}
        canReview={canManage}
        buttonSize="sm"
        row={SettingsRow}
      />
      <PairedServers
        status={status}
        forget={(server) =>
          action(gt`Forget`, { _tag: "forgetServer", instanceId: server.instanceId }, true)
        }
        reverseOf={(server) => {
          const controller = status.controllers.find(
            (candidate) => candidate.controllerId === server.instanceId,
          );
          if (controller === undefined) return null;
          return {
            description: (
              <span className="block">
                {controller.role === "control_fleet_sync"
                  ? gt`It also uses this machine, with full control and sharing.`
                  : controller.role === "control"
                    ? gt`It also uses this machine, with full control.`
                    : gt`It also uses this machine, for chat only.`}
              </span>
            ),
            controls: (
              <>
                <MeshControllerAccess status={status} controller={controller} disabled={disabled} />
                {action(
                  gt`Revoke`,
                  { _tag: "revokeController", controllerId: controller.controllerId },
                  true,
                )}
              </>
            ),
          };
        }}
      />
      {/* A machine paired both ways is shown once, under the machine this one uses. */}
      {status.controllers
        .filter(
          (controller) =>
            !status.servers.some((server) => server.instanceId === controller.controllerId),
        )
        .map((controller) => {
          const device = meshControllerPresence(status, presence, controller.controllerId);
          return (
            <SettingsRow
              key={controller.controllerId}
              title={
                <span className="inline-flex min-w-0 items-center gap-1.5">
                  <MeshControllerDeviceIcon device={device} />
                  {controller.name}
                </span>
              }
              description={
                controller.role === "control_fleet_sync"
                  ? gt`Full control. It can use this machine and sync with it.`
                  : controller.role === "control"
                    ? gt`Full control. It can use this machine.`
                    : gt`Chat only. No terminals, files, previews or SSH on this machine.`
              }
              status={
                <>
                  <MeshControllerPresenceText device={device} />
                  {controller.role === "control_fleet_sync" ? (
                    <FleetPeerSync transport={`controller.${controller.controllerId}`} />
                  ) : null}
                </>
              }
              control={
                <div className="flex flex-wrap items-start justify-end gap-2">
                  <MeshControllerAccess
                    status={status}
                    controller={controller}
                    disabled={disabled}
                  />
                  {action(
                    gt`Revoke`,
                    { _tag: "revokeController", controllerId: controller.controllerId },
                    true,
                  )}
                </div>
              }
            />
          );
        })}
      <FleetConflictRows />
      <MeshPeerRows status={status} action={action} row={SettingsRow} />
    </SettingsSection>
  );
}
