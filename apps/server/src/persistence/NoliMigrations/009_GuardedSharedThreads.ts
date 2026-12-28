import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export const createSharedThreadsIndex = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`
    CREATE INDEX IF NOT EXISTS orchestration_v2_shared_threads
    ON orchestration_v2_projection_threads(thread_id)
    WHERE CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.guestShare.friendId') END IS NOT NULL
  `;
});

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const guarded = yield* sql`
    SELECT 1 FROM sqlite_schema WHERE name = 'orchestration_v2_shared_threads'
      AND instr(sql, 'json_valid') > 0
  `;
  if (guarded.length > 0) return;
  yield* sql`DROP INDEX IF EXISTS orchestration_v2_shared_threads`;
  yield* createSharedThreadsIndex;
});
