/**
 * Turns a selection that names "any account" into one of the harness's real account instances.
 * Every path that starts a turn or calls a harness asks here first, so a virtual instance never
 * reaches an adapter. A selection that names an account passes through while that account can
 * serve; one that is turned off, withdrawn or signed out is refused.
 */
import {
  ANY_ACCOUNT_DRIVERS,
  accountScheduleFor,
  anyAccountDriverOf,
  isApiKeyAccountKind,
  type OrchestrationV2AccountRoute,
} from "@noli/contracts/accountRouting";
import {
  AccountId,
  accountDriverKind,
  accountIdOfInstance,
  type AccountKind,
  type AccountRecord,
} from "@noli/contracts/accounts";
import {
  classifyOpenCodeContainerEndpoint,
  isModelAccountApprovedForProject,
} from "@noli/shared/containerPolicy";
import type { ProjectId } from "@noli/contracts/baseSchemas";
import { PROVIDER_DISPLAY_NAMES } from "@noli/contracts/model";
import type { ModelSelection } from "@noli/contracts/modelSelection";
import { ProviderDriverKind, type ProviderInstanceId } from "@noli/contracts/providerInstance";
import type { ServerProvider } from "@noli/contracts/server";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import { exhaustedUsageWindow, sameModelNames } from "@noli/shared/usageLimits";

import * as AccountStore from "../accounts/AccountStore.ts";
import {
  antigravityContainerQualified,
  CHATGPT_UNSUPPORTED_REASON,
  driverServesTarget,
  type TurnTarget,
  unsupportedDriverReason,
} from "../containers/providerContainerSupport.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as AccountCooldowns from "./AccountCooldowns.ts";
import { type PaceSamples, routeAccount, type ScheduleScores } from "./AccountRouter.ts";

export class AccountRouteUnavailableError extends Schema.TaggedError<AccountRouteUnavailableError>()(
  "AccountRouteUnavailableError",
  { driver: ProviderDriverKind },
) {
  override get message(): string {
    const name = PROVIDER_DISPLAY_NAMES[this.driver] ?? this.driver;
    return `No ${name} account is signed in and enabled. Add or enable one in Settings → Providers.`;
  }
}

/** A turn names one account and that account cannot serve; the router never picks it either. */
export class AccountPinUnavailableError extends Schema.TaggedError<AccountPinUnavailableError>()(
  "AccountPinUnavailableError",
  {
    accountId: AccountId,
    label: Schema.String,
    driver: Schema.optional(ProviderDriverKind),
    state: Schema.Literals(["turned_off", "withdrawn", "needs_sign_in", "cooling"]),
  },
) {
  override get message(): string {
    const any =
      this.driver === undefined
        ? "Any account"
        : `Any ${PROVIDER_DISPLAY_NAMES[this.driver] ?? this.driver} account`;
    switch (this.state) {
      case "turned_off":
        return `${this.label} is turned off. Turn it back on in Settings → Providers, or pick ${any}.`;
      case "withdrawn":
        return `${this.label} was withdrawn from this machine. Add it again in Settings → Providers, or pick ${any}.`;
      case "needs_sign_in":
        return `${this.label} needs a new sign-in. Sign in again in Settings → Providers, or pick ${any}.`;
      case "cooling":
        return `${this.label} can't serve this model right now. Pick ${any}.`;
    }
  }
}

/** The turn runs in a container, or its target is unclear, and this harness cannot run there. */
export class AccountTargetUnsupportedError extends Schema.TaggedError<AccountTargetUnsupportedError>()(
  "AccountTargetUnsupportedError",
  {
    driver: Schema.optional(ProviderDriverKind),
    /** The harness can run there, but not on a ChatGPT sign-in. */
    chatGpt: Schema.optional(Schema.Boolean),
  },
) {
  override get message(): string {
    const { driver } = this;
    if (this.chatGpt === true) return CHATGPT_UNSUPPORTED_REASON;
    return unsupportedDriverReason(
      driver === undefined ? "This provider" : (PROVIDER_DISPLAY_NAMES[driver] ?? driver),
    );
  }
}

/** What the user picked for a run: "any account" when the router chose its account. */
export const pickedSelectionOf = (run: {
  readonly modelSelection: ModelSelection;
  readonly accountRoute?: OrchestrationV2AccountRoute | undefined;
}): ModelSelection =>
  run.accountRoute === undefined
    ? run.modelSelection
    : { ...run.modelSelection, instanceId: run.accountRoute.requestedInstanceId };

export interface AccountResolveInput {
  readonly selection: ModelSelection;
  readonly projectId: ProjectId | null;
  /** The instance the thread last ran on; the router keeps it while it can serve. */
  readonly lastInstanceId?: ProviderInstanceId | undefined;
  /**
   * Accounts treated as cooling with no end, such as the one a turn just failed on, before the
   * cooldown feed has recorded that failure.
   */
  readonly excludeAccountIds?: ReadonlyArray<AccountId> | undefined;
  /**
   * A named account that is cooling or out of quota for the model hands the turn to another account
   * of its harness that can serve now; it keeps the turn again once it can serve.
   */
  readonly allowPinRollover?: boolean | undefined;
  /**
   * A named account that is cooling or out of quota for the model, or excluded, is refused rather
   * than served. Fallback selection skips such an entry; a user's own pin never sets this.
   */
  readonly refuseOutPin?: boolean | undefined;
  /** Where the turn runs. Only accounts whose harness can run there serve it; absent means the host. */
  readonly target?: TurnTarget | undefined;
}

export interface AccountResolution {
  readonly selection: ModelSelection;
  /** Present only when the router chose the account. */
  readonly route?: OrchestrationV2AccountRoute;
  /** When the router's account can serve; later than now only for `soonest_available`. */
  readonly availableAt?: number;
}

/** A cooldown noted under any name the provider gives the model, such as its alias, applies. */
const coolingUnderAnyName = (
  coolingUntil: (accountId: AccountId, model: string, now: number) => number | undefined,
  provider: Parameters<typeof sameModelNames>[0],
  accountId: AccountId,
  model: string,
  now: number,
) => {
  const until = Math.max(
    ...sameModelNames(provider, model).map((name) => coolingUntil(accountId, name, now) ?? 0),
  );
  return until > now ? until : undefined;
};

export class AccountResolver extends Context.Service<
  AccountResolver,
  {
    readonly resolve: (
      input: AccountResolveInput,
    ) => Effect.Effect<
      AccountResolution,
      AccountRouteUnavailableError | AccountPinUnavailableError | AccountTargetUnsupportedError
    >;
  }
>()("noli/routing/AccountResolver") {}

export const make = Effect.gen(function* () {
  const accounts = yield* AccountStore.AccountStore;
  const providers = yield* ProviderRegistry.ProviderRegistry;
  const instances = yield* ProviderInstanceRegistry.ProviderInstanceRegistry;
  const settings = yield* ServerSettings.ServerSettingsService;
  const cooldowns = yield* AccountCooldowns.AccountCooldowns;
  const scores: ScheduleScores = new Map();
  const pace: PaceSamples = new Map();
  const accountKindOf = (
    list: ReadonlyArray<{ readonly id: AccountId; readonly kind: AccountKind }>,
    id: AccountId,
  ) => {
    const kind = list.find((account) => account.id === id)?.kind;
    return kind === undefined ? {} : { accountKind: kind };
  };
  /** How a Codex account is signed in, by its last probe or else by how it was added. */
  const isChatGpt = (
    account: { readonly id: AccountId; readonly kind: AccountKind },
    providerList: ReadonlyArray<ServerProvider>,
  ) =>
    (providerList.find((provider) => accountIdOfInstance(provider.instanceId) === account.id)?.auth
      .type ?? (account.kind === "codex" ? "chatgpt" : undefined)) === "chatgpt";
  /** An Antigravity API key never qualifies; its kind says so before any probe does. */
  const isAntigravityQualified = (
    account: { readonly id: AccountId; readonly kind: AccountKind },
    providerList: ReadonlyArray<ServerProvider>,
  ) =>
    account.kind === "antigravity" &&
    antigravityContainerQualified(
      providerList.find((provider) => accountIdOfInstance(provider.instanceId) === account.id)?.auth
        .type ?? "oauth-personal",
    );
  const routeAny = Effect.fn("AccountResolver.routeAny")(function* (
    driver: ProviderDriverKind,
    input: AccountResolveInput,
  ) {
    const current = yield* settings.getSettings.pipe(Effect.orDie);
    const now = DateTime.toEpochMillis(yield* DateTime.now);
    const coolingUntil = yield* cooldowns.read;
    const schedule = accountScheduleFor(current.accountRouting, driver);
    const providerList = yield* providers.getProviders;
    const all = yield* accounts.list;
    const openCodeEndpointSupportedFor = (
      account: AccountRecord | undefined,
      containerPolicy: (typeof current)["containerPolicy"],
      projectId: AccountResolveInput["projectId"],
    ): boolean | undefined => {
      if (account === undefined || account.kind !== "opencode-api-key") return undefined;
      const baseUrl = account.endpoint?.baseUrl;
      if (baseUrl === undefined || baseUrl.trim().length === 0) return false;
      if (projectId !== null) {
        return isModelAccountApprovedForProject({
          policy: containerPolicy,
          projectId,
          accountId: account.id,
          baseUrl,
        }).allowed;
      }
      return classifyOpenCodeContainerEndpoint(baseUrl).kind === "hosted_https";
    };
    const cannotRunThere = (account: (typeof all)[number]) =>
      accountDriverKind(account.kind) === driver &&
      !driverServesTarget(driver, input.target, {
        chatGpt: isChatGpt(account, providerList),
        antigravityQualified: isAntigravityQualified(account, providerList),
        openCodeEndpointSupported: openCodeEndpointSupportedFor(
          account,
          current.containerPolicy,
          input.projectId,
        ),
      });
    // A subscription that cannot run there still keeps the user's API keys from being billed in its
    // place, unless they allowed that: then a key must be picked by name.
    const keysWithheld =
      !current.accountRouting.apiKeyFallback &&
      all.some(
        (account) =>
          account.enabled && !isApiKeyAccountKind(account.kind) && cannotRunThere(account),
      );
    const routable = all.filter(
      (account) => !cannotRunThere(account) && !(keysWithheld && isApiKeyAccountKind(account.kind)),
    );
    if (
      all.some(cannotRunThere) &&
      !routable.some((account) => accountDriverKind(account.kind) === driver)
    ) {
      const blockedByChatGpt = all.some(
        (account) => cannotRunThere(account) && isChatGpt(account, providerList),
      );
      return yield* new AccountTargetUnsupportedError({
        driver,
        ...(blockedByChatGpt ? { chatGpt: true } : {}),
      });
    }
    const decision = routeAccount(
      {
        driver,
        model: input.selection.model,
        accounts: routable,
        providers: providerList,
        schedule,
        apiKeyFallback: current.accountRouting.apiKeyFallback,
        lastInstanceId: input.lastInstanceId,
        now,
        coolingUntil: (accountId, model) =>
          input.excludeAccountIds?.includes(accountId) === true
            ? Number.POSITIVE_INFINITY
            : coolingUnderAnyName(
                coolingUntil,
                providerList.find(
                  (provider) => accountIdOfInstance(provider.instanceId) === accountId,
                ),
                accountId,
                model,
                now,
              ),
        // The account's own switch covers this machine; a project can still switch it off.
        instanceEnabled: (instanceId) =>
          input.projectId === null ||
          current.projectSettingsOverrides[input.projectId]?.providerInstances?.[instanceId]
            ?.enabled !== false,
      },
      scores,
      pace,
    );
    // The trace keeps why each account was passed over, so a surprising pick can be read back.
    yield* Effect.annotateCurrentSpan({
      "routing.driver": driver,
      "routing.picked": decision?.instanceId ?? "none",
      "routing.reason": decision?.reason ?? "none",
      "routing.skipped": (decision?.skipped ?? [])
        .map((entry) => `${entry.accountId}:${entry.reason}`)
        .join(","),
    });
    if (decision === undefined) return yield* new AccountRouteUnavailableError({ driver });
    return {
      selection: { ...input.selection, instanceId: decision.instanceId },
      route: {
        requestedInstanceId: input.selection.instanceId,
        accountId: decision.accountId,
        ...accountKindOf(routable, decision.accountId),
        schedule,
        reason: decision.reason,
        skipped: decision.skipped,
      },
      availableAt: decision.availableAt,
    } satisfies AccountResolution;
  });

  /** Whether a named account is cooling or out of quota for the model right now. */
  const pinIsOut = Effect.fn("AccountResolver.pinIsOut")(function* (
    accountId: AccountId,
    selection: ModelSelection,
  ) {
    const now = DateTime.toEpochMillis(yield* DateTime.now);
    const provider = (yield* providers.getProviders).find(
      (candidate) => candidate.instanceId === selection.instanceId,
    );
    if (
      coolingUnderAnyName(yield* cooldowns.read, provider, accountId, selection.model, now) !==
      undefined
    ) {
      return true;
    }
    return (
      provider !== undefined && exhaustedUsageWindow(provider, now, selection.model) !== undefined
    );
  });

  /** A harness that cannot run where the turn does would be refused, or worse, start on the host. */
  const requireTarget = Effect.fnUntraced(function* (input: AccountResolveInput) {
    if (input.target === undefined || input.target === "host") return;
    const { instanceId } = input.selection;
    const accountId = accountIdOfInstance(instanceId);
    const account =
      accountId === undefined
        ? undefined
        : (yield* accounts.list).find((candidate) => candidate.id === accountId);
    const driver =
      (account === undefined ? undefined : accountDriverKind(account.kind)) ??
      (yield* instances.getInstance(instanceId))?.driverKind ??
      anyAccountDriverOf(instanceId);
    const providerList = yield* providers.getProviders;
    const chatGpt = account !== undefined && isChatGpt(account, providerList);
    const antigravityQualified =
      account === undefined
        ? driver === "antigravity" &&
          antigravityContainerQualified(
            providerList.find((provider) => provider.instanceId === instanceId)?.auth.type ??
              "oauth-personal",
          )
        : isAntigravityQualified(account, providerList);
    const currentSettings = yield* settings.getSettings.pipe(Effect.orDie);
    const openCodeEndpointSupported =
      account !== undefined && account.kind === "opencode-api-key"
        ? account.endpoint?.baseUrl !== undefined && account.endpoint.baseUrl.trim().length > 0
          ? input.projectId !== null
            ? isModelAccountApprovedForProject({
                policy: currentSettings.containerPolicy,
                projectId: input.projectId,
                accountId: account.id,
                baseUrl: account.endpoint.baseUrl,
              }).allowed
            : classifyOpenCodeContainerEndpoint(account.endpoint.baseUrl).kind === "hosted_https"
          : false
        : undefined;
    if (
      driverServesTarget(driver, input.target, {
        chatGpt,
        openCodeEndpointSupported,
        antigravityQualified,
      })
    ) {
      return;
    }
    return yield* new AccountTargetUnsupportedError({
      ...(driver === undefined ? {} : { driver }),
      ...(driverServesTarget(driver, input.target) ? { chatGpt } : {}),
    });
  });

  return AccountResolver.of({
    resolve: Effect.fn("AccountResolver.resolve")(function* (input) {
      yield* requireTarget(input);
      const pinnedAccountId = accountIdOfInstance(input.selection.instanceId);
      if (pinnedAccountId !== undefined) {
        const pinned = (yield* accounts.list).find((account) => account.id === pinnedAccountId);
        const state =
          pinned === undefined
            ? undefined
            : !pinned.enabled || pinned.state === "disabled"
              ? ("turned_off" as const)
              : pinned.state === "ready"
                ? undefined
                : pinned.state;
        const pinnedDriver = pinned === undefined ? undefined : accountDriverKind(pinned.kind);
        if (pinned !== undefined && state !== undefined) {
          return yield* new AccountPinUnavailableError({
            accountId: pinned.id,
            label: pinned.label,
            ...(pinnedDriver === undefined ? {} : { driver: pinnedDriver }),
            state,
          });
        }
        if (
          input.refuseOutPin === true &&
          pinned !== undefined &&
          (input.excludeAccountIds?.includes(pinnedAccountId) === true ||
            (yield* pinIsOut(pinnedAccountId, input.selection)))
        ) {
          return yield* new AccountPinUnavailableError({
            accountId: pinned.id,
            label: pinned.label,
            ...(pinnedDriver === undefined ? {} : { driver: pinnedDriver }),
            state: "cooling",
          });
        }
        if (
          input.allowPinRollover === true &&
          pinnedDriver !== undefined &&
          ANY_ACCOUNT_DRIVERS.includes(pinnedDriver) &&
          (yield* pinIsOut(pinnedAccountId, input.selection))
        ) {
          const routed = yield* routeAny(pinnedDriver, input).pipe(
            Effect.orElseSucceed(() => undefined),
          );
          // Another account that is out too would fail the same way; the pin keeps the turn.
          if (routed !== undefined && routed.route.reason !== "soonest_available") return routed;
        }
        return { selection: input.selection };
      }
      const driver = anyAccountDriverOf(input.selection.instanceId);
      // A registered instance under a driver's id is that instance, not "any account".
      if (
        driver === undefined ||
        (yield* instances.getInstance(input.selection.instanceId)) !== undefined
      ) {
        return { selection: input.selection };
      }
      return yield* routeAny(driver, input);
    }),
  });
});

/** Carries the one in-memory cooldown table; layers memoize by reference, so the feed shares it. */
export const layer = Layer.effect(AccountResolver, make).pipe(
  Layer.provideMerge(AccountCooldowns.layer),
);
