import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  // Expiring a provisional share can remove the last invitation inside a trigger.
  yield* sql`
    CREATE TRIGGER friend_last_removed AFTER DELETE ON friends
    WHEN NOT EXISTS (SELECT 1 FROM friends)
    BEGIN
      UPDATE friend_settings SET cleanup_pending=1 WHERE enabled=0 AND cleanup_pending=0;
    END
  `;
});
