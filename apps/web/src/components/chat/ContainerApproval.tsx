import { useAtomValue } from "@effect/atom-react";
import {
  isAtomCommandInterrupted,
  squashAtomCommandFailure,
} from "@noli/client-runtime/state/runtime";
import type { RuntimeRequestId } from "@noli/contracts/baseSchemas";
import type { ContainerApprovalAnswer, ContainerApprovalDetail } from "@noli/contracts/containers";
import type { ScopedThreadRef } from "@noli/contracts/environment";
import { msg, T, useGT, useMessages, Var, type Msg } from "gt-react";
import { useState } from "react";

import { containerEnvironment } from "../../state/containers";
import { useServerConfigs } from "../../state/entities";
import { useAtomCommand } from "../../state/use-atom-command";
import { Button } from "../ui/button";
import {
  isContainerPolicyConflict,
  resolveContainerApprovalChoices,
} from "./containerApproval.logic";
import { Exact, Fact, Facts, Headline, useApprovalProjectTitle } from "./DockerApproval";

const ANSWER_LABELS: Readonly<Record<ContainerApprovalAnswer, string | Msg>> = {
  decline: msg({ context: "verb, response to an approval request" })`Decline`,
  allowThread: msg("Allow for this thread"),
  allowProject: msg("Always for this project"),
  allowRo: msg("Allow read only"),
  allowRw: msg("Allow read and write"),
};

function useApprovalMachineLabel(thread: ScopedThreadRef | null): string {
  const gt = useGT();
  const configs = useServerConfigs();
  return (
    (thread === null ? undefined : configs.get(thread.environmentId)?.environment.label) ??
    gt`this machine`
  );
}

/** Read-only notice rendered when a viewer lacks terminal access or answers are unavailable. */
export function ContainerApprovalReadOnlyNotice() {
  return (
    <p className="text-muted-foreground">
      <T>Answering container requests needs terminal access to this machine.</T>
    </p>
  );
}

function formatConnectionTtl(ttlMs: number): string {
  const totalMinutes = Math.max(1, Math.round(ttlMs / 60_000));
  const hours = Math.floor(totalMinutes / 60);
  const minutes = totalMinutes % 60;
  if (hours > 0 && minutes > 0) return `${hours}h ${minutes}m`;
  if (hours > 0) return `${hours}h`;
  return `${minutes}m`;
}

/**
 * What a Container approval asks: a site egress request, a host folder share request, or a
 * container-to-container connection request.
 */
export function ContainerApprovalQuestion({
  detail,
  thread,
}: {
  readonly detail: ContainerApprovalDetail;
  readonly prompt?: string | undefined;
  readonly thread: ScopedThreadRef | null;
}) {
  const gt = useGT();
  const machineLabel = useApprovalMachineLabel(thread);

  if (detail._tag === "site") {
    const address = `${detail.host}:${detail.port}`;
    return (
      <div className="flex min-w-0 flex-col gap-2.5">
        <Headline>
          <T>
            Let this container reach{" "}
            <Var>
              <code dir="ltr" className="font-chrome text-sm">
                <Exact text={detail.host} />
              </code>
            </Var>
            ?
          </T>
        </Headline>
        <Facts>
          <Fact label={gt({ context: "Container approval fact: host and port" })`address`}>
            <code dir="ltr" className="font-chrome text-xs">
              <Exact text={address} />
            </code>
          </Fact>
          <Fact label={gt({ context: "Container approval fact: what a yes leads to" })`after yes`}>
            <T>Any program in the container can send data there, including your code.</T>
          </Fact>
          <Fact label={gt({ context: "Container approval fact: when a grant stops" })`ends`}>
            <T>When you revoke it in the Container tab.</T>
          </Fact>
        </Facts>
      </div>
    );
  }

  if (detail._tag === "connection") {
    const targetName = detail.targetThreadTitle?.trim() || detail.targetThreadId;
    const duration = formatConnectionTtl(detail.ttlMs);
    return (
      <div className="flex min-w-0 flex-col gap-2.5">
        <Headline>
          <T>
            Let this container connect to{" "}
            <Var>
              <code dir="ltr" className="font-chrome text-sm">
                <Exact text={targetName} />
              </code>
            </Var>
            ?
          </T>
        </Headline>
        <Facts>
          <Fact label={gt({ context: "Container approval fact: target container" })`target`}>
            <code dir="ltr" className="font-chrome text-xs">
              <Exact text={targetName} />
            </code>
            {detail.direction === "outbound" && detail.targetEnvironmentLabel !== undefined ? (
              <span className="block text-muted-foreground">
                <T>
                  on{" "}
                  <bdi>
                    <Var>{detail.targetEnvironmentLabel}</Var>
                  </bdi>
                </T>
              </span>
            ) : null}
          </Fact>
          <Fact label={gt({ context: "Container approval fact: TCP port number" })`port`}>
            <code dir="ltr" className="font-chrome text-xs">
              <Exact text={String(detail.targetPort)} />
            </code>
          </Fact>
          <Fact
            label={gt({ context: "Container approval fact: temporary grant duration" })`duration`}
          >
            <code dir="ltr" className="font-chrome text-xs">
              <Exact text={duration} />
            </code>
          </Fact>
          <Fact label={gt({ context: "Container approval fact: when a grant stops" })`ends`}>
            <T>When the lease expires, you revoke it, or either container restarts.</T>
          </Fact>
        </Facts>
      </div>
    );
  }

  return (
    <div className="flex min-w-0 flex-col gap-2.5">
      <Headline>
        <T>
          Share{" "}
          <Var>
            <code dir="ltr" className="font-chrome text-sm">
              <Exact text={detail.path} />
            </code>
          </Var>{" "}
          with this container?
        </T>
      </Headline>
      <Facts>
        <Fact label={gt({ context: "Container approval fact: a host folder" })`folder`}>
          <code dir="ltr" className="font-chrome text-xs">
            <Exact text={detail.path} />
          </code>
          {detail.resolvedPath !== undefined && detail.resolvedPath !== detail.path ? (
            <span className="block text-muted-foreground">
              <T>
                resolves to{" "}
                <Var>
                  <code dir="ltr" className="font-chrome text-xs">
                    <Exact text={detail.resolvedPath} />
                  </code>
                </Var>
              </T>
            </span>
          ) : null}
        </Fact>
        <Fact label={gt({ context: "Container approval fact: read or read-write mode" })`access`}>
          {detail.requestedMode === "rw"
            ? gt({ context: "folder access permission" })`Read and write`
            : gt({ context: "folder access permission" })`Read only`}
        </Fact>
        <Fact label={gt({ context: "Container approval fact: container restart effect" })`restart`}>
          <T>The container restarts. Running programs stop.</T>
        </Fact>
        {detail.requestedMode === "rw" ? (
          <Fact label={gt({ context: "Container approval fact: what a yes leads to" })`after yes`}>
            <T>
              Files it writes there can run on{" "}
              <bdi>
                <Var>{machineLabel}</Var>
              </bdi>{" "}
              when you open or build them.
            </T>
          </Fact>
        ) : null}
      </Facts>
    </div>
  );
}

/**
 * The answers a Container approval accepts that this client's scopes permit, sent through
 * `container.answerApproval`: the server holds the request, so no provider answers it.
 */
export function ContainerApprovalActions({
  thread,
  requestId,
  detail,
  className,
}: {
  readonly thread: ScopedThreadRef;
  readonly requestId: RuntimeRequestId;
  readonly detail: ContainerApprovalDetail;
  readonly className?: string;
}) {
  const gt = useGT();
  const m = useMessages();
  const project = useApprovalProjectTitle(thread);
  const machineLabel = useApprovalMachineLabel(thread);
  const answer = useAtomCommand(containerEnvironment.answerApproval, {
    label: "answer Container approval",
    reportFailure: false,
  });
  const [responding, setResponding] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const input = (choice: ContainerApprovalAnswer) => ({
    threadId: thread.threadId,
    requestId,
    answer: choice,
  });
  const permission = containerEnvironment.answerApproval.permissionAtom;
  const permitted: Readonly<Record<ContainerApprovalAnswer, boolean>> = {
    decline: useAtomValue(permission(thread.environmentId, input("decline"))),
    allowThread: useAtomValue(permission(thread.environmentId, input("allowThread"))),
    allowProject: useAtomValue(permission(thread.environmentId, input("allowProject"))),
    allowRo: useAtomValue(permission(thread.environmentId, input("allowRo"))),
    allowRw: useAtomValue(permission(thread.environmentId, input("allowRw"))),
  };

  const { answers, primaryChoice } = resolveContainerApprovalChoices(detail, permitted);

  const send = async (choice: ContainerApprovalAnswer) => {
    if (responding) return;
    setResponding(true);
    setError(null);
    const result = await answer({ environmentId: thread.environmentId, input: input(choice) });
    if (result._tag === "Failure" && !isAtomCommandInterrupted(result)) {
      const failure = squashAtomCommandFailure(result);
      if (isContainerPolicyConflict(failure)) {
        setError(
          gt`Project container rules changed while you were answering. Choose again to apply your decision.`,
        );
      } else {
        setError(
          failure instanceof Error ? failure.message : gt`Failed to submit approval decision.`,
        );
      }
    }
    setResponding(false);
  };

  const label = (choice: ContainerApprovalAnswer): string => {
    if (choice === "allowProject" && project !== null) {
      return gt`Always for ${{ project }}`;
    }
    return m(ANSWER_LABELS[choice]);
  };

  if (answers.length === 0) {
    return <ContainerApprovalReadOnlyNotice />;
  }

  return (
    <>
      <div className="flex min-w-0 flex-wrap items-center gap-2 border-t border-dashed border-warning/40 pt-2.5">
        <span className="me-auto text-xs text-muted-foreground">
          {detail._tag === "site" ? (
            <T>
              Provider keys stay on{" "}
              <bdi>
                <Var>{machineLabel}</Var>
              </bdi>
              .
            </T>
          ) : (
            <T>The agent is waiting.</T>
          )}
        </span>
        <div className={className}>
          {answers.map((choice) => (
            <Button
              key={choice}
              size="sm-multiline"
              variant={choice === primaryChoice ? "default" : "outline"}
              disabled={responding}
              onClick={() => void send(choice)}
            >
              {label(choice)}
            </Button>
          ))}
        </div>
      </div>
      {error !== null ? (
        <p role="alert" className="text-destructive">
          {error}
        </p>
      ) : null}
    </>
  );
}
