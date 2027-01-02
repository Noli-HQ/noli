import type {
  ContainerEngineIssueKind,
  ContainerEngineStatus,
  ContainerHostForkSummary,
  ExecutionTarget,
} from "@noli/contracts/containers";
import type { ProviderInstanceId } from "@noli/contracts/providerInstance";

/**
 * Where a thread runs, or will run once its first message is accepted. A thread the server knows
 * keeps its own target. A draft's choice stands even on a machine without containers, where the
 * send is refused instead of moving to the host.
 */
export function resolveRunInTarget(input: {
  /** The thread's own target, or null for an unsent draft. */
  readonly threadTarget: ExecutionTarget | null;
  readonly draftTarget: ExecutionTarget | undefined;
  readonly containersSupported: boolean;
  readonly defaultTarget: ExecutionTarget;
}): ExecutionTarget {
  if (input.threadTarget !== null) return input.threadTarget;
  if (input.draftTarget !== undefined) return input.draftTarget;
  return input.containersSupported ? input.defaultTarget : "host";
}

/**
 * What an unsent draft's stored target must become to follow the machine and project default, or
 * undefined when it already does or the user chose one. `null` clears an inherited Container.
 */
export function inheritedRunInChange(input: {
  readonly draftTarget: ExecutionTarget | undefined;
  readonly draftTargetExplicit: boolean;
  readonly containersSupported: boolean;
  readonly defaultTarget: ExecutionTarget;
}): "container" | null | undefined {
  if (input.draftTargetExplicit) return undefined;
  const inherited =
    input.containersSupported && input.defaultTarget === "container" ? "container" : undefined;
  if (input.draftTarget === inherited) return undefined;
  return inherited ?? null;
}

/**
 * Whether a draft is still in a container after it moves machine. The user's own choice and every
 * automatic move keep it there. A machine the user picks applies its own default to the rest.
 */
export function staysInContainer(input: {
  readonly draftTarget: ExecutionTarget | undefined;
  readonly draftTargetExplicit: boolean;
  readonly automatic: boolean;
  readonly destination: {
    readonly containersSupported: boolean;
    readonly defaultTarget: ExecutionTarget;
  };
}): boolean {
  if (input.draftTarget === "container" && (input.draftTargetExplicit || input.automatic)) {
    return true;
  }
  if (input.draftTargetExplicit || input.automatic) return false;
  return input.destination.containersSupported && input.destination.defaultTarget === "container";
}

/** Why a draft cannot start in a container here, whichever account it uses. */
export type ContainerDraftBlock =
  | { readonly kind: "machine_unsupported" }
  | { readonly kind: "needs_git" }
  | { readonly kind: "engine"; readonly issue: ContainerEngineIssueKind };

export function containerDraftBlock(input: {
  readonly target: ExecutionTarget;
  readonly containersSupported: boolean;
  /** False only once the project folder is known not to be a Git repository of its own. */
  readonly isGitProject: boolean;
  /** Null while it loads: the server checks again before it accepts the thread. */
  readonly engineStatus: ContainerEngineStatus | null;
}): ContainerDraftBlock | null {
  if (input.target !== "container") return null;
  if (!input.containersSupported) return { kind: "machine_unsupported" };
  if (!input.isGitProject) return { kind: "needs_git" };
  if (input.engineStatus !== null && input.engineStatus.status !== "ready") {
    return { kind: "engine", issue: input.engineStatus.status };
  }
  return null;
}

interface ContainerAccount {
  readonly instanceId: ProviderInstanceId;
  readonly displayName: string;
  readonly snapshot: { readonly containerSupport?: "supported" | "unsupported" };
}

const NO_UNSUPPORTED_ACCOUNTS: ReadonlyMap<ProviderInstanceId, string> = new Map();

/** Names of the accounts that cannot run in a container. Support the server left out counts as none. */
export function unsupportedContainerAccounts(
  target: ExecutionTarget,
  accounts: ReadonlyArray<ContainerAccount>,
): ReadonlyMap<ProviderInstanceId, string> {
  if (target !== "container") return NO_UNSUPPORTED_ACCOUNTS;
  return new Map(
    accounts.flatMap((account) =>
      account.snapshot.containerSupport === "supported"
        ? []
        : [[account.instanceId, account.displayName] as const],
    ),
  );
}

/** The selected accounts that cannot run in a container, each named once. */
export function selectedUnsupportedAccounts(
  unsupported: ReadonlyMap<ProviderInstanceId, string>,
  selected: ReadonlyArray<ProviderInstanceId>,
): ReadonlyArray<string> {
  return [
    ...new Set(
      selected.flatMap((instanceId) => {
        const name = unsupported.get(instanceId);
        return name === undefined ? [] : [name];
      }),
    ),
  ];
}

export type ContainerNotice =
  | (ContainerDraftBlock & { readonly phase: "draft" })
  | {
      readonly kind: "engine";
      readonly phase: "thread";
      readonly issue: ContainerEngineIssueKind;
    }
  | { readonly kind: "account"; readonly names: ReadonlyArray<string> }
  | { readonly kind: "needs_rebuild" }
  | { readonly kind: "pending_restart" };

/**
 * What the composer says about a container, most blocking first. A machine or engine problem
 * hides the account notice, because fixing the account would not let the message through yet.
 */
export function resolveContainerNotices(input: {
  readonly target: ExecutionTarget;
  readonly draftBlock: ContainerDraftBlock | null;
  readonly thread: {
    readonly needsRebuild: boolean;
    readonly engineIssue: ContainerEngineIssueKind | null;
    readonly pendingRestart: boolean;
  } | null;
  readonly unsupportedAccounts: ReadonlyArray<string>;
}): ReadonlyArray<ContainerNotice> {
  if (input.target !== "container") return [];
  const account: ReadonlyArray<ContainerNotice> =
    input.unsupportedAccounts.length === 0
      ? []
      : [{ kind: "account", names: input.unsupportedAccounts }];
  if (input.thread === null) {
    return input.draftBlock === null ? account : [{ ...input.draftBlock, phase: "draft" }];
  }
  if (input.thread.engineIssue !== null) {
    return [{ kind: "engine", phase: "thread", issue: input.thread.engineIssue }];
  }
  if (input.thread.needsRebuild) return [{ kind: "needs_rebuild" }, ...account];
  return input.thread.pendingRestart ? [{ kind: "pending_restart" }, ...account] : account;
}

export interface UnreleasedHostFork {
  readonly heldCount: number;
  /** False while only this client's own note says so, which the user may then dismiss. */
  readonly confirmed: boolean;
}

/**
 * What a Host fork still holds back, or null for a thread that holds nothing. The server decides
 * once it has answered. Until then the client that confirmed the fork goes by its own note.
 */
export function unreleasedHostFork(
  /** Undefined until the server answers, and null when the thread is no fork. */
  served: ContainerHostForkSummary | null | undefined,
  remembered: number | null,
): UnreleasedHostFork | null {
  if (served === undefined) {
    return remembered === null ? null : { heldCount: remembered, confirmed: false };
  }
  return served === null || served.releasedAt !== null
    ? null
    : { heldCount: served.heldCount, confirmed: true };
}
