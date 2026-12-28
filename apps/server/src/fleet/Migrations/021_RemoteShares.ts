import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`CREATE TABLE friend_remote (
    id TEXT PRIMARY KEY, machine TEXT NOT NULL, label TEXT NOT NULL, thread TEXT NOT NULL,
    friend TEXT REFERENCES friends(id) ON DELETE SET NULL, title TEXT NOT NULL,
    controller TEXT, generation TEXT, created INTEGER NOT NULL, ended INTEGER,
    reported INTEGER NOT NULL DEFAULT 0, phase TEXT NOT NULL DEFAULT 'reserved',
    tailnet TEXT NOT NULL, gateway TEXT NOT NULL
  ) WITHOUT ROWID`;
  yield* sql`CREATE INDEX friend_remote_machine ON friend_remote(machine,id)`;
  yield* sql`CREATE INDEX friend_remote_friend ON friend_remote(friend,machine)`;
  yield* sql`CREATE TABLE friend_disabled (
    friend TEXT NOT NULL REFERENCES friends(id) ON DELETE CASCADE,
    machine TEXT NOT NULL, label TEXT NOT NULL, PRIMARY KEY(friend,machine)
  ) WITHOUT ROWID`;
  yield* sql`CREATE TABLE friend_attempts (id TEXT PRIMARY KEY, created INTEGER NOT NULL) WITHOUT ROWID`;
  yield* sql`CREATE INDEX friend_attempts_created ON friend_attempts(created)`;
});
