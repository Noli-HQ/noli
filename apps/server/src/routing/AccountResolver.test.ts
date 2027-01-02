import { AccountId, accountInstanceId, type AccountRecord } from "@noli/contracts/accounts";
import { ProviderDriverKind, ProviderInstanceId } from "@noli/contracts/providerInstance";
import type { ServerProvider } from "@noli/contracts/server";
import { it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { expect } from "vite-plus/test";

import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as AccountCooldowns from "./AccountCooldowns.ts";
import * as AccountResolver from "./AccountResolver.ts";
import * as AccountResolverTestkit from "./AccountResolver.testkit.ts";
import { withAnyAccountProviders } from "./anyAccountProviders.ts";

const signedIn = AccountId.make("00000000-0000-4000-8000-000000000001");
const signedOut = AccountId.make("00000000-0000-4000-8000-000000000002");
const keyed = AccountId.make("00000000-0000-4000-8000-000000000003");
const codex = ProviderDriverKind.make("codex");

const account = (id: AccountId, state: AccountRecord["state"], order: number): AccountRecord => ({
  id,
  kind: "codex",
  label: "Codex",
  identity: {},
  state,
  scope: "fleet",
  enabled: true,
  order,
  weight: 1,
  credentialGeneration: 0,
});

const snapshot = (id: AccountId) =>
  ({
    instanceId: accountInstanceId(id),
    driver: codex,
    enabled: true,
    installed: true,
    version: null,
    status: "ready",
    auth: { status: "authenticated" },
    checkedAt: "2026-12-12T12:00:00.000Z",
    models: [{ slug: "gpt-5", name: "GPT-5" }],
    slashCommands: [],
    skills: [],
  }) as unknown as ServerProvider;

const providers = [snapshot(signedIn), snapshot(signedOut)];

const layerWith = (
  accounts: ReadonlyArray<AccountRecord>,
  snapshots: ReadonlyArray<ServerProvider>,
  settings: Parameters<typeof ServerSettings.layerTest>[0] = {},
) =>
  Layer.fresh(AccountResolver.layer).pipe(
    Layer.provide(
      Layer.mergeAll(
        AccountResolverTestkit.layerAccounts(accounts, snapshots),
        ServerSettings.layerTest(settings),
        ProviderInstanceRegistry.layerEmpty,
      ),
    ),
  );
const layer = layerWith(
  [account(signedOut, "needs_sign_in", 0), account(signedIn, "ready", 1)],
  providers,
);

it.layer(layer)("AccountResolver", (it) => {
  it.effect("maps the text-generation default `codex` to the signed-in Codex account", () =>
    Effect.gen(function* () {
      const resolver = yield* AccountResolver.AccountResolver;
      const resolved = yield* resolver.resolve({
        selection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5" },
        projectId: null,
      });
      expect(resolved.selection.instanceId).toBe(accountInstanceId(signedIn));
      expect(resolved.route).toEqual({
        requestedInstanceId: "codex",
        accountId: signedIn,
        // Pinned on the route, so the turn's cost keeps its class if the account goes.
        accountKind: "codex",
        schedule: "your_order",
        reason: "schedule",
        skipped: [{ accountId: signedOut, reason: "not_ready" }],
      });
    }),
  );

  it.effect("passes a pinned account through without a route", () =>
    Effect.gen(function* () {
      const selection = { instanceId: accountInstanceId(signedIn), model: "gpt-5" };
      const resolved = yield* (yield* AccountResolver.AccountResolver).resolve({
        selection,
        projectId: null,
      });
      expect(resolved).toEqual({ selection });
    }),
  );

  it.effect.each([
    ["claudeAgent", "container", false],
    // Both Codex accounts here are ChatGPT sign-ins.
    ["codex", "container", true],
    ["opencode", "container", true],
    ["antigravity", "container", true],
    ["codex", "unknown", true],
    ["opencode", "host", false],
  ] as const)("a %s turn in a %s target is refused: %s", ([driver, target, refused]) =>
    Effect.gen(function* () {
      const resolution = yield* (yield* AccountResolver.AccountResolver)
        .resolve({
          selection: { instanceId: ProviderInstanceId.make(driver), model: "gpt-5" },
          projectId: null,
          target,
        })
        .pipe(Effect.result);
      // An account that is missing here fails too, but never for where the turn runs.
      expect(
        resolution._tag === "Failure" &&
          resolution.failure._tag === "AccountTargetUnsupportedError",
      ).toBe(refused);
    }),
  );

  it.effect.each([
    { apiKeyFallback: true, pick: "codex", served: true },
    // The user's keys are never billed in a subscription's place without their say.
    { apiKeyFallback: false, pick: "codex", served: false },
    { apiKeyFallback: false, pick: accountInstanceId(keyed), served: true },
    { apiKeyFallback: true, pick: accountInstanceId(signedIn), served: false },
  ])(
    "a container turn on $pick runs on the API key, never on ChatGPT (fallback $apiKeyFallback)",
    ({ apiKeyFallback, pick, served }) =>
      Effect.gen(function* () {
        const resolver = yield* AccountResolver.AccountResolver;
        const selection = { instanceId: ProviderInstanceId.make(pick), model: "gpt-5" };
        const contained = yield* resolver
          .resolve({ selection, projectId: null, target: "container" })
          .pipe(Effect.result);
        if (served) {
          expect(contained).toMatchObject({
            _tag: "Success",
            success: { selection: { instanceId: accountInstanceId(keyed) } },
          });
        } else {
          expect(contained).toMatchObject({
            _tag: "Failure",
            failure: { _tag: "AccountTargetUnsupportedError", chatGpt: true },
          });
        }
        // On the host nothing changes: the subscription leads.
        const host = yield* resolver.resolve({ selection, projectId: null });
        expect(host.selection.instanceId).toBe(
          pick === accountInstanceId(keyed) ? pick : accountInstanceId(signedIn),
        );
      }).pipe(
        Effect.provide(
          layerWith(
            [
              account(signedIn, "ready", 0),
              { ...account(keyed, "ready", 1), kind: "codex-api-key" },
            ],
            [snapshot(signedIn), snapshot(keyed)],
            { accountRouting: { apiKeyFallback } },
          ),
        ),
      ),
  );

  it.effect("treats an excluded account as cooling, before any cooldown is recorded", () =>
    Effect.gen(function* () {
      const resolved = yield* (yield* AccountResolver.AccountResolver).resolve({
        selection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5" },
        projectId: null,
        excludeAccountIds: [signedIn],
      });
      // The only ready account is out, so the router can name it only as what frees up first.
      expect(resolved.route?.reason).toBe("soonest_available");
    }),
  );

  it.effect("fails when the harness has no account that can sign in", () =>
    Effect.gen(function* () {
      const failure = yield* Effect.flip(
        (yield* AccountResolver.AccountResolver).resolve({
          selection: { instanceId: ProviderInstanceId.make("claudeAgent"), model: "opus" },
          projectId: null,
        }),
      );
      expect(failure._tag).toBe("AccountRouteUnavailableError");
    }),
  );

  it.effect("refuses a turn pinned to an account that needs a new sign-in", () =>
    Effect.gen(function* () {
      const failure = yield* Effect.flip(
        (yield* AccountResolver.AccountResolver).resolve({
          selection: { instanceId: accountInstanceId(signedOut), model: "gpt-5" },
          projectId: null,
        }),
      );
      expect(failure).toBeInstanceOf(AccountResolver.AccountPinUnavailableError);
      expect(failure.message).toBe(
        "Codex needs a new sign-in. Sign in again in Settings → Providers, or pick Any Codex account.",
      );
    }),
  );
});

const turnedOff = AccountId.make("00000000-0000-4000-8000-000000000003");

it.layer(
  AccountResolver.layer.pipe(
    Layer.provide(
      Layer.mergeAll(
        AccountResolverTestkit.layerAccounts(
          [{ ...account(turnedOff, "ready", 0), enabled: false }, account(signedIn, "ready", 1)],
          [snapshot(turnedOff), snapshot(signedIn)],
        ),
        ServerSettings.layerTest({}),
        ProviderInstanceRegistry.layerEmpty,
      ),
    ),
  ),
)("AccountResolver with an account turned off", (it) => {
  it.effect("routes any account past it, even when the thread last ran on it", () =>
    Effect.gen(function* () {
      const resolved = yield* (yield* AccountResolver.AccountResolver).resolve({
        selection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5" },
        projectId: null,
        lastInstanceId: accountInstanceId(turnedOff),
      });
      expect(resolved.selection.instanceId).toBe(accountInstanceId(signedIn));
      expect(resolved.route?.skipped).toEqual([{ accountId: turnedOff, reason: "disabled" }]);
    }),
  );

  it.effect("refuses a turn pinned to it, naming the account and the way out", () =>
    Effect.gen(function* () {
      const failure = yield* Effect.flip(
        (yield* AccountResolver.AccountResolver).resolve({
          selection: { instanceId: accountInstanceId(turnedOff), model: "gpt-5" },
          projectId: null,
        }),
      );
      expect(failure).toMatchObject({
        _tag: "AccountPinUnavailableError",
        accountId: turnedOff,
        state: "turned_off",
      });
      expect(failure.message).toBe(
        "Codex is turned off. Turn it back on in Settings → Providers, or pick Any Codex account.",
      );
    }),
  );
});

it('offers one "Any Codex account" instance with the accounts\' models', () => {
  const listed = withAnyAccountProviders(providers);
  expect(listed[0]).toMatchObject({
    instanceId: "codex",
    displayName: "Any Codex account",
    enabled: true,
  });
  expect(listed[0]?.models.map((model) => model.slug)).toEqual(["gpt-5"]);
  expect(withAnyAccountProviders([])).toEqual([]);
});

const pinned = AccountId.make("00000000-0000-4000-8000-000000000004");
const spare = AccountId.make("00000000-0000-4000-8000-000000000005");

it.layer(
  AccountResolver.layer.pipe(
    Layer.provideMerge(
      Layer.mergeAll(
        AccountResolverTestkit.layerAccounts(
          [account(pinned, "ready", 0), account(spare, "ready", 1)],
          [snapshot(pinned), snapshot(spare)],
        ),
        ServerSettings.layerTest({}),
        ProviderInstanceRegistry.layerEmpty,
      ),
    ),
  ),
)("AccountResolver with a pinned account at its usage limit", (it) => {
  const limit = (accountId: AccountId) =>
    Effect.gen(function* () {
      yield* (yield* AccountCooldowns.AccountCooldowns).noteFailure({
        accountId,
        model: "gpt-5",
        failure: {
          class: "usage_limit",
          reason: "usage_limit",
          message: "Limit reached.",
          code: null,
          retryable: null,
          resetAt: "2099-01-01T00:00:00.000Z",
        },
        now: 0,
      });
    });
  const selection = { instanceId: accountInstanceId(pinned), model: "gpt-5" };

  it.effect("hands the turn to another account only when allowed, keeping the pick", () =>
    Effect.gen(function* () {
      yield* limit(pinned);
      const resolver = yield* AccountResolver.AccountResolver;
      const kept = yield* resolver.resolve({ selection, projectId: null });
      expect(kept).toEqual({ selection });
      const moved = yield* resolver.resolve({ selection, projectId: null, allowPinRollover: true });
      expect(moved.selection.instanceId).toBe(accountInstanceId(spare));
      // The thread's pick stays the pinned account; only this turn runs elsewhere.
      expect(moved.route?.requestedInstanceId).toBe(accountInstanceId(pinned));
    }),
  );

  it.effect("keeps the pin when every other account is out too", () =>
    Effect.gen(function* () {
      yield* limit(pinned);
      yield* limit(spare);
      const resolved = yield* (yield* AccountResolver.AccountResolver).resolve({
        selection,
        projectId: null,
        allowPinRollover: true,
      });
      expect(resolved).toEqual({ selection });
    }),
  );
});

const spent = AccountId.make("00000000-0000-4000-8000-000000000006");
const other = AccountId.make("00000000-0000-4000-8000-000000000007");
// The harness's default is an alias of a slug, so a cooldown noted under one applies to the other.
const aliased = (id: AccountId) =>
  ({
    ...snapshot(id),
    models: [
      { slug: "gpt-5", name: "GPT-5", aliases: ["codex-default"] },
      { slug: "gpt-5-mini", name: "GPT-5 mini" },
    ],
  }) as unknown as ServerProvider;

it.layer(
  AccountResolver.layer.pipe(
    Layer.provideMerge(
      Layer.mergeAll(
        AccountResolverTestkit.layerAccounts(
          [account(spent, "ready", 0), account(other, "ready", 1)],
          [aliased(spent), aliased(other)],
        ),
        ServerSettings.layerTest({}),
        ProviderInstanceRegistry.layerEmpty,
      ),
    ),
  ),
)("AccountResolver during fallback selection", (it) => {
  it.effect("refuses a pin that cannot serve the model, and only when asked", () =>
    Effect.gen(function* () {
      // A model-scoped limit under the alias cools that model only.
      yield* (yield* AccountCooldowns.AccountCooldowns).noteFailure({
        accountId: spent,
        model: "codex-default",
        failure: {
          class: "usage_limit",
          reason: "usage_limit",
          message: "Limit reached.",
          code: null,
          retryable: null,
          resetAt: "2099-01-01T00:00:00.000Z",
          usageLimitWindow: "seven_day_opus",
        },
        now: 0,
      });
      const resolver = yield* AccountResolver.AccountResolver;
      const selection = { instanceId: accountInstanceId(spent), model: "gpt-5" };
      // A user's pin is never refused.
      expect(yield* resolver.resolve({ selection, projectId: null })).toEqual({ selection });
      const refused = yield* resolver
        .resolve({ selection, projectId: null, refuseOutPin: true })
        .pipe(Effect.flip);
      expect(refused).toMatchObject({ _tag: "AccountPinUnavailableError", state: "cooling" });
      // The account's other models still serve.
      const mini = { ...selection, model: "gpt-5-mini" };
      expect(
        yield* resolver.resolve({ selection: mini, projectId: null, refuseOutPin: true }),
      ).toEqual({ selection: mini });
      // An excluded account is refused before its cooldown is recorded.
      const excluded = yield* resolver
        .resolve({
          selection: { instanceId: accountInstanceId(other), model: "gpt-5" },
          projectId: null,
          excludeAccountIds: [other],
          refuseOutPin: true,
        })
        .pipe(Effect.flip);
      expect(excluded).toMatchObject({ state: "cooling" });
      // The router skips the account for the slug as well as the alias.
      const routed = yield* resolver.resolve({
        selection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5" },
        projectId: null,
      });
      expect(routed.selection.instanceId).toBe(accountInstanceId(other));
    }),
  );
});
