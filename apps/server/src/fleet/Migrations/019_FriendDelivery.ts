import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`ALTER TABLE friend_settings ADD COLUMN issued_address TEXT`;
  yield* sql`ALTER TABLE friend_settings ADD COLUMN prior_address TEXT`;
  yield* sql`CREATE TABLE friend_delivery(
    address TEXT NOT NULL REFERENCES friend_connections(address) ON DELETE CASCADE,
    share TEXT NOT NULL, id TEXT NOT NULL, text TEXT NOT NULL, title TEXT NOT NULL,
    status TEXT NOT NULL, PRIMARY KEY(address,share,id)
  ) WITHOUT ROWID`;
  yield* sql`CREATE TABLE friend_delivery_files(
    address TEXT NOT NULL, share TEXT NOT NULL, id TEXT NOT NULL, ordinal INTEGER NOT NULL,
    name TEXT NOT NULL, mime TEXT NOT NULL, data TEXT NOT NULL,
    PRIMARY KEY(address,share,id,ordinal),
    FOREIGN KEY(address,share,id) REFERENCES friend_delivery(address,share,id) ON DELETE CASCADE
  ) WITHOUT ROWID`;
});
