import { assert, describe, it } from "@effect/vitest";
import { ContainerDeleteConfirmationStaleError } from "@noli/contracts/containers";
import * as SqlError from "effect/sql/SqlError";

import { toPersistenceSqlError } from "../persistence/Errors.ts";
import { dispatchErrorCode, userFacingDispatchErrorMessage } from "./UserFacingErrors.ts";

describe("userFacingDispatchErrorMessage", () => {
  it("keeps unknown SQL failures contextual without exposing driver text or parameters", () => {
    const cause = Object.assign(new Error("private-query-data"), { errcode: 1 });
    const error = new SqlError.SqlError({ reason: SqlError.classifySqliteError(cause) });
    const message = userFacingDispatchErrorMessage({
      cause: toPersistenceSqlError("OrchestrationEventStore.append:query")(error),
    });

    assert.include(message, "server could not complete this database request");
    assert.include(message, "server logs");
    assert.notInclude(message, "private-query-data");
  });
});

describe("dispatchErrorCode", () => {
  it("emits delete_confirmation_stale when ContainerDeleteConfirmationStaleError is in the cause chain", () => {
    const inner = new ContainerDeleteConfirmationStaleError({
      reason: "Thread thread-a has an active run; stop it and preview deletion again.",
    });
    assert.strictEqual(
      dispatchErrorCode(inner.message, { _tag: "OrchestratorDispatchError", cause: inner }),
      "delete_confirmation_stale",
    );
    assert.strictEqual(dispatchErrorCode("Unrelated failure", new Error("boom")), undefined);
  });
});
