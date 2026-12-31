import { RegistryContext, useAtomValue } from "@effect/atom-react";
import { type ConnectionTarget, meshInstanceId } from "@noli/client-runtime/connection";
import { thrownErrorMessage } from "@noli/client-runtime/errors";
import type { EnvironmentId } from "@noli/contracts/baseSchemas";
import { formatRelativeTimeLabel } from "@noli/client-runtime/relative-time";
import { MeshError, meshUpdateRunning, type MeshUpdateStatus } from "@noli/contracts/mesh";
import * as Cause from "effect/Cause";
import * as Schema from "effect/Schema";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { useGT, useMessages } from "gt-react";
import { useContext, useState } from "react";

import { useNowMinute } from "~/hooks/useNowMinute";
import { type AskedCheck, isChecking, updateInOrder } from "~/mesh/followUpdate";
import {
  followServerUpdate,
  meshRequestUpdate,
  meshServerUpdateAtom,
  serverCheckAskedAtom,
} from "~/mesh/updates";
import { getDesktopUpdatesBridge } from "~/updates/desktopUpdates";
import { DesktopOwnUpdate } from "~/updates/DesktopUpdateSettings";
import { usePrimaryEnvironmentId } from "~/state/environments";
import { useAtomCommand } from "~/state/use-atom-command";
import { Button } from "../ui/button";

export type MeshServerUpdateResult = AsyncResult.AsyncResult<MeshUpdateStatus, unknown>;

const isMeshError = Schema.is(MeshError);

/** The server can start an update now. */
export const meshUpdateOffered = (result: MeshServerUpdateResult) =>
  AsyncResult.isSuccess(result) &&
  result.value.canUpdate &&
  result.value.offer !== undefined &&
  !meshUpdateRunning(result.value);

export const meshUpdateChecking = (result: MeshServerUpdateResult, asked: AskedCheck | null) =>
  isChecking(AsyncResult.isSuccess(result) ? result.value : null, asked, result.waiting);

/** The key of a server's failure below; `null` is this machine. */
export const updateFailureKey = (instanceId: string | null) => instanceId ?? "";

export type MeshServerUpdateController = ReturnType<typeof useMeshServerUpdate>;

/**
 * Asks servers, through this machine's server, to update themselves, then follows each. `null` is
 * this machine, which goes last. Answers the failures to show, by server.
 */
export function useMeshServerUpdate(environmentId: EnvironmentId | null) {
  const gt = useGT();
  const m = useMessages();
  const registry = useContext(RegistryContext);
  const request = useAtomCommand(meshRequestUpdate, { reportFailure: false });
  const [pending, setPending] = useState(false);
  const [failures, setFailures] = useState<Readonly<Record<string, string>>>({});
  const start = async (instanceIds: ReadonlyArray<string | null>) => {
    if (environmentId === null) return;
    // The versions on screen at the click: a later answer must not change what it installs, and a
    // request that names none installs whatever is offered by then.
    const releases = new Map(
      instanceIds.flatMap((instanceId) => {
        const shown = registry.get(meshServerUpdateAtom(environmentId, instanceId));
        const release = AsyncResult.isSuccess(shown) ? shown.value.offer?.version : undefined;
        return release === undefined ? [] : [[instanceId, release] as const];
      }),
    );
    setPending(true);
    const answers = await updateInOrder([...releases.keys()], async (instanceId) => {
      const key = updateFailureKey(instanceId);
      const update = meshServerUpdateAtom(environmentId, instanceId);
      const result = await request({
        environmentId,
        input: {
          ...(instanceId === null ? {} : { instanceId }),
          release: releases.get(instanceId)!,
        },
      });
      if (result._tag === "Success") {
        followServerUpdate(registry, environmentId, instanceId, result.value);
        return [key, null] as const;
      }
      registry.refresh(update);
      const error = Cause.squash(result.cause);
      return [
        key,
        isMeshError(error)
          ? thrownErrorMessage(error, m)
          : instanceId === null
            ? gt`Noli did not answer. Try again.`
            : gt`Noli Mesh did not answer.`,
      ] as const;
    });
    setFailures((current) => {
      const next = { ...current };
      for (const [key, failure] of answers) {
        if (failure === null) delete next[key];
        else next[key] = failure;
      }
      return next;
    });
    setPending(false);
  };
  return { start, pending, failures };
}

/**
 * True when `result` represents a failure that `MeshServerUpdateText` renders (excludes routine
 * offline `unavailable` errors and non-Mesh failures on remote machines).
 */
export function isVisibleServerUpdateFailure(
  result: MeshServerUpdateResult,
  asked?: AskedCheck | null,
  own = false,
): boolean {
  if (!AsyncResult.isFailure(result)) return false;
  const error = Cause.squash(result.cause);
  if (!isMeshError(error)) {
    return own && Boolean(asked);
  }
  return error.reason !== "unavailable";
}

/**
 * What a server's update looks like from here, or null when there is nothing to say. `asked`: the
 * check a click here started, or null; left out where checks are beside the point. `own`: it is
 * this machine's server.
 */
export function MeshServerUpdateText({
  result,
  asked,
  own = false,
}: {
  readonly result: MeshServerUpdateResult;
  readonly asked?: AskedCheck | null;
  readonly own?: boolean;
}) {
  const gt = useGT();
  const m = useMessages();
  // The minute tick keeps "Last checked" current while this is shown.
  const now = Date.parse(`${useNowMinute()}:00Z`);
  if (asked !== undefined && meshUpdateChecking(result, asked)) return gt`Checking for updates…`;
  if (AsyncResult.isFailure(result)) {
    const error = Cause.squash(result.cause);
    if (!isMeshError(error)) {
      return own && asked ? gt`Noli did not answer. Try again.` : null;
    }
    if (error.reason === "denied") {
      return gt`That server no longer lets this device in. Pair with it again.`;
    }
    // An offline machine is common and shows as offline elsewhere.
    return error.reason !== "unavailable" ? thrownErrorMessage(error, m) : null;
  }
  if (!AsyncResult.isSuccess(result)) return null;
  const status = result.value;
  const { attempt, offer } = status;

  function offerText(version: string): string {
    if (status.canUpdate) return gt`Noli ${{ version }} is available.`;
    if (own) {
      return gt`Noli ${{ version }} is available, but this installation cannot update itself from here.`;
    }
    switch (status.reason) {
      case "desktop":
        return gt`Update the desktop app on that machine.`;
      case "not_installed":
        return gt`Noli was unpacked there but not installed, so it cannot update itself. Update it on that machine.`;
      case "package_manager":
        return gt`It was installed from the .deb package. Install the newer .deb on that machine, then restart its service.`;
      case "no_package":
        return gt`Noli ${{ version }} has no package for that machine.`;
      case "no_service":
        return gt`It does not run as a service, so it cannot restart itself. Update it on that machine.`;
      default:
        return gt`It cannot update itself from here.`;
    }
  }

  /** Why the last check did not say whether there is a newer version, or null when it did. */
  function checkText(click: AskedCheck | null): string | null {
    if (status.checking === undefined) {
      return click === null ? null : gt`It runs an older Noli that cannot check when asked.`;
    }
    switch (status.checkError?.code) {
      case undefined:
        return click !== null && status.checkedAt === undefined
          ? gt`The check did not run. Try again.`
          : null;
      case "off":
        return gt`An administrator manages Noli updates.`;
      case "rate_limited":
        return gt`GitHub has rate-limited update checks. Try again later.`;
      case "refused":
        return gt`The latest release did not pass Noli's checks.`;
      case "unreachable":
        return gt`Could not reach GitHub to check for updates.`;
      default:
        return gt`The check did not run. Try again.`;
    }
  }

  if (attempt !== undefined && meshUpdateRunning(status)) {
    return gt`Updating to Noli ${{ version: attempt.to }}…`;
  }
  const check = asked === undefined ? null : checkText(asked);
  if (attempt !== undefined) {
    const unfinished = own
      ? gt`The update to Noli ${{ version: attempt.to }} did not finish.`
      : status.desktop === true
        ? gt`The update to Noli ${{ version: attempt.to }} did not finish. Open Noli on that machine to see why.`
        : gt`The update to Noli ${{ version: attempt.to }} did not finish. Run ${{ command: "noli update" }} on that machine to see why.`;
    return [unfinished, check].filter(Boolean).join(" ");
  }
  // Without a newer version there is nothing to update, so why it can't is beside the point.
  if (offer === undefined) {
    if (check !== null || asked === undefined || status.checkedAt === undefined) return check;
    return gt`Up to date. Last checked ${{
      time: formatRelativeTimeLabel(new Date(status.checkedAt).toISOString(), m, now),
    }}.`;
  }
  // An offer outlives a check that failed, so both are said.
  return [offerText(offer.version), check].filter(Boolean).join(" ");
}

/** Version-skew notices: updates the Mesh server that is behind, when this session may. */
export function MeshServerUpdateAction({
  target,
  controller,
}: {
  readonly target: ConnectionTarget;
  readonly controller?: MeshServerUpdateController;
}) {
  const environmentId = usePrimaryEnvironmentId();
  const instanceId = meshInstanceId(target);
  const allowed = useAtomValue(meshRequestUpdate.permissionAtom(environmentId));
  if (environmentId === null || instanceId === null || !allowed) return null;
  return (
    <FollowedServerUpdate
      environmentId={environmentId}
      instanceId={instanceId}
      {...(controller ? { controller } : {})}
    />
  );
}

/** This machine's own Noli update: its desktop app's, or its server's when this session may maintain it. */
export function OwnUpdate({
  controller,
}: {
  readonly controller?: MeshServerUpdateController;
} = {}) {
  return getDesktopUpdatesBridge() ? (
    <DesktopOwnUpdate />
  ) : (
    <OwnServerUpdate {...(controller ? { controller } : {})} />
  );
}

function OwnServerUpdate({ controller }: { readonly controller?: MeshServerUpdateController }) {
  const environmentId = usePrimaryEnvironmentId();
  const allowed = useAtomValue(meshRequestUpdate.permissionAtom(environmentId, {}));
  if (environmentId === null || !allowed) return null;
  return (
    <FollowedServerUpdate
      environmentId={environmentId}
      instanceId={null}
      {...(controller ? { controller } : {})}
    />
  );
}

function FollowedServerUpdate({
  environmentId,
  instanceId,
  controller,
}: {
  readonly environmentId: EnvironmentId;
  /** Null for this machine's own server. */
  readonly instanceId: string | null;
  readonly controller?: MeshServerUpdateController;
}) {
  const gt = useGT();
  const result = useAtomValue(meshServerUpdateAtom(environmentId, instanceId));
  const asked = useAtomValue(serverCheckAskedAtom(environmentId, instanceId));
  const fallback = useMeshServerUpdate(controller === undefined ? environmentId : null);
  const { start, pending, failures } = controller ?? fallback;
  const failure = failures[updateFailureKey(instanceId)];
  return (
    <div className="flex flex-wrap items-center gap-2 text-xs">
      <span className="text-muted-foreground">
        {instanceId === null ? (
          <MeshServerUpdateText result={result} asked={asked} own />
        ) : (
          <MeshServerUpdateText result={result} />
        )}
      </span>
      {meshUpdateOffered(result) ? (
        <Button
          size="xs"
          variant="outline"
          disabled={pending}
          onClick={() => void start([instanceId])}
        >
          {gt({ context: "verb, installs a newer version" })`Update`}
        </Button>
      ) : null}
      {failure === undefined ? null : (
        <span role="alert" className="text-destructive">
          {failure}
        </span>
      )}
    </div>
  );
}
