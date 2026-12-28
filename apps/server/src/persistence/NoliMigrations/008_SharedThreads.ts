import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`
    CREATE INDEX IF NOT EXISTS orchestration_v2_shared_threads
    ON orchestration_v2_projection_threads(thread_id)
    WHERE json_extract(payload_json, '$.guestShare.friendId') IS NOT NULL
  `;
});
