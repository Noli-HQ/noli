import type { AuthEnvironmentScope, AuthSessionState } from "@noli/contracts/auth";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import * as Atom from "effect/reactivity/Atom";

/** A signed-in session with exactly `scopes`, for a test that replaces `sessionStateAtom`. */
export function grantedSession(scopes: ReadonlyArray<AuthEnvironmentScope>) {
  const session: AuthSessionState = {
    authenticated: true,
    scopes: [...scopes],
    permissions: [...scopes],
    auth: {
      policy: "remote-reachable",
      bootstrapMethods: ["one-time-token"],
      sessionMethods: ["bearer-access-token"],
      sessionCookieName: "noli_session",
    },
  };
  return Atom.make(AsyncResult.success(session)).pipe(Atom.keepAlive);
}
