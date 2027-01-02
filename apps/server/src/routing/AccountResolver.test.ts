import { AccountId, accountInstanceId, type AccountRecord } from "@noli/contracts/accounts";
import { ProjectId } from "@noli/contracts/baseSchemas";
import { DEFAULT_CONTAINER_POLICY } from "@noli/contracts/containers";
import { ProviderDriverKind, ProviderInstanceId } from "@noli/contracts/providerInstance";
import type { ServerProvider } from "@noli/contracts/server";
import { computeModelEndpointFingerprint } from "@noli/shared/containerPolicy";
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

const ocProject = ProjectId.make("project:oc-resolver");
const ocHostedId = AccountId.make("00000000-0000-4000-8000-000000000011");
const ocApprovedLocalId = AccountId.make("00000000-0000-4000-8000-000000000012");
const ocUnapprovedLocalId = AccountId.make("00000000-0000-4000-8000-000000000013");
const ocPrivateIpId = AccountId.make("00000000-0000-4000-8000-000000000014");
const ocDriftedLocalId = AccountId.make("00000000-0000-4000-8000-000000000015");
const opencodeDriver = ProviderDriverKind.make("opencode");

const ocAccount = (id: AccountId, baseUrl: string, order: number): AccountRecord => ({
  id,
  kind: "opencode-api-key",
  label: `OpenCode ${order}`,
  identity: {},
  state: "ready",
  scope: "this_machine",
  enabled: true,
  order,
  weight: 1,
  credentialGeneration: 1,
  endpoint: {
    api: "openaiCompatible",
    baseUrl,
    models: ["qwen2.5-coder:32b"],
  },
});

const ocSnapshot = (id: AccountId) =>
  ({
    instanceId: accountInstanceId(id),
    driver: opencodeDriver,
    enabled: true,
    installed: true,
    version: null,
    status: "ready",
    auth: { status: "authenticated" },
    checkedAt: "2027-01-01T00:00:00.000Z",
    models: [{ slug: "qwen2.5-coder:32b", name: "Qwen 2.5 Coder 32B" }],
    slashCommands: [],
    skills: [],
  }) as unknown as ServerProvider;

it.layer(
  layerWith(
    [
      ocAccount(ocUnapprovedLocalId, "http://127.0.0.1:11435/v1", 0),
      ocAccount(ocHostedId, "https://api.example.com/v1", 1),
      ocAccount(ocApprovedLocalId, "http://127.0.0.1:11434/v1", 2),
      ocAccount(ocPrivateIpId, "https://172.16.0.50:8080/v1", 3),
      ocAccount(ocDriftedLocalId, "http://127.0.0.1:11439/v1", 4),
    ],
    [
      ocSnapshot(ocUnapprovedLocalId),
      ocSnapshot(ocHostedId),
      ocSnapshot(ocApprovedLocalId),
      ocSnapshot(ocPrivateIpId),
      ocSnapshot(ocDriftedLocalId),
    ],
    {
      containerPolicy: {
        ...DEFAULT_CONTAINER_POLICY,
        projects: {
          [ocProject]: {
            allowedSites: [],
            sharedFolders: [],
            modelAccounts: [
              {
                accountId: ocApprovedLocalId,
                endpointFingerprint: computeModelEndpointFingerprint("http://127.0.0.1:11434/v1")!,
                approvedAt: "2027-01-01T00:00:00.000Z",
              },
              {
                accountId: ocDriftedLocalId,
                // Approved for port 11436, but account now points at 11439.
                endpointFingerprint: computeModelEndpointFingerprint("http://127.0.0.1:11436/v1")!,
                approvedAt: "2027-01-01T00:00:00.000Z",
              },
            ],
          },
        },
      },
    },
  ),
)("AccountResolver OpenCode container policy", (it) => {
  it.effect(
    "routes hosted HTTPS and approved loopback accounts in containers, rejects unapproved/private/drifted pins, and never withholds valid OpenCode API keys",
    () =>
      Effect.gen(function* () {
        const resolver = yield* AccountResolver.AccountResolver;

        // 1. Pinned hosted HTTPS OpenCode account succeeds for container target.
        const hosted = yield* resolver.resolve({
          selection: {
            instanceId: accountInstanceId(ocHostedId),
            model: "qwen2.5-coder:32b",
          },
          projectId: ocProject,
          target: "container",
        });
        expect(hosted.selection.instanceId).toBe(accountInstanceId(ocHostedId));

        // 2. Pinned approved local loopback OpenCode account succeeds for container target.
        const approvedLocal = yield* resolver.resolve({
          selection: {
            instanceId: accountInstanceId(ocApprovedLocalId),
            model: "qwen2.5-coder:32b",
          },
          projectId: ocProject,
          target: "container",
        });
        expect(approvedLocal.selection.instanceId).toBe(accountInstanceId(ocApprovedLocalId));

        // 3. Pinned unapproved loopback, private LAN IP, and drifted fingerprint fail closed
        // without misreporting chatGpt: true.
        for (const blockedId of [ocUnapprovedLocalId, ocPrivateIpId, ocDriftedLocalId]) {
          const err = yield* resolver
            .resolve({
              selection: {
                instanceId: accountInstanceId(blockedId),
                model: "qwen2.5-coder:32b",
              },
              projectId: ocProject,
              target: "container",
            })
            .pipe(Effect.flip);
          expect(err._tag).toBe("AccountTargetUnsupportedError");
          if (err._tag === "AccountTargetUnsupportedError") {
            expect(err.chatGpt).toBeUndefined();
          }
        }
      }),
  );
});

it.layer(
  layerWith(
    [ocAccount(ocUnapprovedLocalId, "http://127.0.0.1:11435/v1", 0)],
    [ocSnapshot(ocUnapprovedLocalId)],
    { containerPolicy: DEFAULT_CONTAINER_POLICY },
  ),
)("AccountResolver OpenCode all-unapproved container error", (it) => {
  it.effect("does not set chatGpt: true when an OpenCode account cannot run in containers", () =>
    Effect.gen(function* () {
      const resolver = yield* AccountResolver.AccountResolver;
      const err = yield* resolver
        .resolve({
          selection: {
            instanceId: accountInstanceId(ocUnapprovedLocalId),
            model: "qwen2.5-coder:32b",
          },
          projectId: ocProject,
          target: "container",
        })
        .pipe(Effect.flip);
      expect(err._tag).toBe("AccountTargetUnsupportedError");
      if (err._tag === "AccountTargetUnsupportedError") {
        expect(err.chatGpt).toBeUndefined();
      }
    }),
  );
});
