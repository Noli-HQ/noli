import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  // Pairing generations must never enter thread events, snapshots or fleet replication.
  yield* sql`CREATE TABLE friend_host_grants (
    id TEXT PRIMARY KEY, gateway TEXT NOT NULL, thread TEXT NOT NULL, friend TEXT NOT NULL,
    controller TEXT, generation TEXT, tailnet TEXT NOT NULL
  ) WITHOUT ROWID`;
});
