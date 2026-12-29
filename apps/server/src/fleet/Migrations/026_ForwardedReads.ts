import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  // Older readers insert both friend_opened columns positionally after a rollback.
  yield* sql`CREATE TABLE friend_forwarded_reads (
    address TEXT NOT NULL, share TEXT NOT NULL,
    PRIMARY KEY(address,share),
    FOREIGN KEY(address,share) REFERENCES friend_opened(address,share) ON DELETE CASCADE
  ) WITHOUT ROWID`;
});
