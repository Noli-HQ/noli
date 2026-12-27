import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  // Stop, unpair and expiry can all beat the original client's rollback.
  // Never leave a window to renew an invitation whose Check never succeeded.
  const discard = sql`
    DELETE FROM friends WHERE id=OLD.friend AND joined IS NULL
      AND NOT EXISTS (SELECT 1 FROM friend_shares WHERE friend=OLD.friend)
      AND NOT EXISTS (SELECT 1 FROM friend_remote WHERE friend=OLD.friend);
  `;
  yield* sql`
    CREATE TRIGGER friend_cancel_invite AFTER UPDATE OF friend ON friend_remote
    WHEN OLD.friend IS NOT NULL AND NEW.friend IS NULL AND OLD.phase<>'ready'
    BEGIN ${discard} END
  `;
  yield* sql`
    CREATE TRIGGER friend_expire_invite AFTER DELETE ON friend_remote
    WHEN OLD.friend IS NOT NULL AND OLD.phase<>'ready'
    BEGIN ${discard} END
  `;
});
