import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`ALTER TABLE friend_settings ADD COLUMN provider TEXT NOT NULL DEFAULT 'tailscale_funnel'`;
  yield* sql`ALTER TABLE friend_settings ADD COLUMN cleanup_revision INTEGER NOT NULL DEFAULT 0`;
  yield* sql`ALTER TABLE friend_settings ADD COLUMN custom_hostname TEXT`;
  yield* sql`ALTER TABLE friend_settings ADD COLUMN loopback_port INTEGER NOT NULL DEFAULT 7444`;
  yield* sql`DROP TRIGGER IF EXISTS friend_last_removed`;
  // Only Funnel maintains a persistent tailnet public name requiring cleanup when the last friend leaves.
  yield* sql`
    CREATE TRIGGER friend_last_removed AFTER DELETE ON friends
    WHEN NOT EXISTS (SELECT 1 FROM friends)
    BEGIN
      UPDATE friend_settings
      SET cleanup_pending = 1, cleanup_revision = cleanup_revision + 1
      WHERE provider = 'tailscale_funnel' AND enabled = 0 AND cleanup_pending = 0;
    END
  `;
});
