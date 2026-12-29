import { AccountId, accountInstanceId, type AccountRecord } from "@noli/contracts/accounts";
import { EnvironmentId } from "@noli/contracts/baseSchemas";
import type { ServerProvider } from "@noli/contracts/server";
import { DEFAULT_SERVER_SETTINGS } from "@noli/contracts/settings";
import { describe, expect, it } from "vite-plus/test";

import {
  buildProviderRows,
  findProviderRow,
  openProviderPage,
  type ProvidersEnvironment,
} from "./providersMatrix.ts";

type Auth = Partial<ServerProvider["auth"]>;
interface Claude {
  readonly auth: Auth;
  readonly name?: string;
}

const environment = (
  id: string,
  claudes: ReadonlyArray<Claude>,
  loaded = true,
): ProvidersEnvironment => {
  const accounts = claudes.map(({ name, auth }, order): AccountRecord => ({
    id: AccountId.make(`00000000-0000-4000-8000-${String(order).padStart(12, "0")}`),
    kind: "claude",
    label: name ?? "Claude",
    identity: {},
    state: auth.status === "unauthenticated" ? "needs_sign_in" : "ready",
    scope: "this_machine",
    enabled: true,
    order,
    weight: 1,
    credentialGeneration: 1,
  }));
  return {
    environmentId: EnvironmentId.make(id),
    label: id,
    machine: "server",
    online: true,
    canManage: true,
    canWriteSettings: true,
    config: loaded
      ? ({
          environment: { label: id, capabilities: {} },
          settings: DEFAULT_SERVER_SETTINGS,
        } as unknown as ProvidersEnvironment["config"])
      : null,
    accounts,
    providers: claudes.map(
      ({ auth }, index) =>
        ({
          instanceId: accountInstanceId(accounts[index]!.id),
          driver: "claudeAgent",
          enabled: true,
          installed: true,
          status: "ready",
          auth: { status: "authenticated", ...auth },
        }) as unknown as ServerProvider,
    ),
  };
};
const maya = { email: "maya@example.com", workspaceId: "personal" };
const work = { email: "maya@example.com", workspaceId: "work" };
const signedOut: Auth = { status: "unauthenticated" };

/** Each Claude row's name, its cells' states, and the place that tells it from a namesake. */
const claudeRows = (environments: ReadonlyArray<ProvidersEnvironment>) =>
  buildProviderRows(environments, [], null)
    .filter(({ driver }) => driver === "claudeAgent")
    .map((row) =>
      [
        row.detail === undefined ? row.name : `${row.name} (${row.detail})`,
        ...environments.map(
          ({ environmentId }) => row.states.get(environmentId)?.kind ?? "missing",
        ),
      ].join(" | "),
    );

describe("provider accounts across environments", () => {
  it("shares a row only when nothing says the accounts differ", () => {
    expect(
      claudeRows([
        environment("mac", [{ auth: maya }]),
        environment("mini", [{ auth: { email: "Maya@example.com" } }]),
        environment("box", [{ auth: signedOut }]),
      ]),
    ).toEqual(["Claude | on | on | sign-in"]);
    // One email in two workspaces is two accounts, and a signed-out one could be either.
    expect(
      claudeRows([
        environment("mac", [{ auth: maya }]),
        environment("mini", [{ auth: work }]),
        environment("box", [{ auth: signedOut }]),
      ]),
    ).toEqual([
      "Claude (box) | none | none | sign-in",
      "Claude (mac) | on | none | none",
      "Claude (mini) | none | on | none",
    ]);
    // An endpoint that couldn't be read fits one account, or either of two that differ by it.
    const proxied = { ...maya, endpoint: "https://proxy.example.com" };
    const unread = { ...maya, endpointUnknown: true };
    expect(
      claudeRows([
        environment("mac", [{ auth: unread }]),
        environment("mini", [{ auth: proxied }]),
      ]),
    ).toEqual(["Claude | on | on"]);
    // Fuller in another part than the accounts it could be, in either order.
    const byEmail = (endpoint: string) => ({ auth: { email: maya.email, endpoint } });
    for (const [left, right] of [
      ["https://p.example.com", "https://q.example.com"],
      ["https://q.example.com", "https://p.example.com"],
    ] as const) {
      expect(
        claudeRows([
          environment("mac", [{ auth: unread }]),
          environment("mini", [byEmail(left)]),
          environment("box", [byEmail(right)]),
        ]).toSorted(),
      ).toEqual([
        "Claude (box) | none | none | on",
        "Claude (mac) | on | none | none",
        "Claude (mini) | none | on | none",
      ]);
    }
  });

  it("matches added accounts by name and account", () => {
    expect(
      claudeRows([
        environment("mac", [{ auth: maya }, { auth: work, name: "Work" }]),
        environment("mini", [{ auth: maya }, { auth: work, name: "work" }]),
        environment("box", [{ auth: maya }, { auth: maya, name: "Work" }]),
        environment("slow", [], false),
      ]),
    ).toEqual([
      "Claude | on | on | on | unknown",
      "Claude · Work (mac, mini) | on | on | none | unknown",
      "Claude · Work (box) | none | none | on | unknown",
    ]);
    // A matching identity cannot merge differently named accounts.
    const instances = [
      environment("mac", [{ auth: maya, name: "Alpha" }]),
      environment("mini", [{ auth: maya, name: "alpha" }]),
      environment("box", [{ auth: maya, name: "Beta" }]),
    ];
    for (const environments of [instances, instances.toReversed()]) {
      const rows = buildProviderRows(environments, [], null);
      expect(
        rows
          .filter(({ driver }) => driver === "claudeAgent")
          .map(({ added }) => [...added].toSorted())
          .toSorted(),
      ).toEqual([["box"], ["mac", "mini"]]);
    }
    // Signed out, a third machine cannot choose between two identities with the same name.
    expect(
      claudeRows([
        instances[0]!,
        environment("mini", [{ auth: work, name: "Alpha" }]),
        environment("box", [{ auth: signedOut, name: "Alpha" }]),
      ]),
    ).toContain("Claude · Alpha (box) | none | none | sign-in");
  });

  it("keeps an open page on its account while environments drop out in turn", () => {
    const offline = (id: string) => ({ ...environment(id, [], false), online: false });
    const mac = environment("mac", [{ auth: maya }]);
    const mini = environment("mini", [{ auth: maya }]);
    const rowsOf = (...environments: ProvidersEnvironment[]) =>
      buildProviderRows(environments, [], null).filter(({ driver }) => driver === "claudeAgent");
    let page = openProviderPage(rowsOf(mac, mini)[0]!.keys);
    const visit = (...environments: ProvidersEnvironment[]) => {
      const found = findProviderRow(rowsOf(...environments), page);
      page = found.page;
      return found.row?.cells.map((cell) => cell.environment.label) ?? null;
    };

    // Its first environment can be gone before the page first shows.
    expect(visit(offline("mac"), mini)).toEqual(["mini"]);
    expect(visit(mac, mini)).toEqual(["mac", "mini"]);
    expect(visit(offline("mac"), offline("mini"))).toBeNull();
    expect(visit(mac, offline("mini"))).toEqual(["mac"]);
    // Signed in to another account there meanwhile, it is no longer this page's.
    expect(visit(offline("mac"), environment("mini", [{ auth: work }]))).toBeNull();
    expect(visit(mac, environment("mini", [{ auth: work }]))).toEqual(["mac"]);

    // Changing the label and signing out splits the row until the same account returns.
    const alpha = (auth: Auth) =>
      environment("mac", [{ auth, name: auth === signedOut ? "Away" : "Alpha" }]);
    const other = environment("mini", [{ auth: maya, name: "Alpha" }]);
    page = openProviderPage(rowsOf(alpha(maya), other)[0]!.keys);
    expect(visit(alpha(maya), other)).toEqual(["mac", "mini"]);
    expect(visit(alpha(signedOut), other)).toEqual(["mini"]);
    expect(visit(alpha(work), other)).toEqual(["mini"]);
    expect(visit(alpha(signedOut), offline("mini"))).toBeNull();
    expect(visit(alpha(maya), offline("mini"))).toEqual(["mac"]);

    // Opened while the endpoint couldn't be read, it learns it and then holds on to it.
    const endpoint = "https://proxy.example.com";
    const unread = environment("mac", [{ auth: { ...maya, endpointUnknown: true } }]);
    page = openProviderPage(rowsOf(unread)[0]!.keys);
    expect(visit(unread)).toEqual(["mac"]);
    expect(visit(environment("mac", [{ auth: { ...maya, endpoint } }]))).toEqual(["mac"]);
    expect(visit(unread)).toEqual(["mac"]);
    expect(visit(mac)).toBeNull();
  });
});
