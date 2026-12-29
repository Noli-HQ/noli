import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  // Existing rows were all forwarded. An older reader writes only friend_opened, leaving origin unknown.
  yield* sql`ALTER TABLE friend_forwarded_reads ADD COLUMN forwarded INTEGER NOT NULL DEFAULT 1`;
});
