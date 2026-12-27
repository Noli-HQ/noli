import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`CREATE TABLE friend_settings (singleton INTEGER PRIMARY KEY CHECK(singleton=1),enabled INTEGER NOT NULL, name TEXT NOT NULL, public_name TEXT NOT NULL)`;
  yield* sql`CREATE TABLE friends (id TEXT PRIMARY KEY, name TEXT, credential TEXT UNIQUE, invite TEXT UNIQUE, expires INTEGER NOT NULL, joined INTEGER, seen INTEGER NOT NULL DEFAULT 0, controller TEXT, generation TEXT, invited_by TEXT)`;
  yield* sql`CREATE TABLE friend_shares (id TEXT PRIMARY KEY, friend TEXT NOT NULL REFERENCES friends(id) ON DELETE CASCADE, thread TEXT NOT NULL, controller TEXT, generation TEXT)`;
  yield* sql`CREATE INDEX friend_shares_friend ON friend_shares(friend)`;
  yield* sql`CREATE INDEX friend_shares_thread ON friend_shares(thread)`;
  yield* sql`CREATE TABLE friend_connections (address TEXT PRIMARY KEY, name TEXT NOT NULL, status TEXT NOT NULL)`;
  yield* sql`CREATE TABLE friend_opened (address TEXT NOT NULL REFERENCES friend_connections(address) ON DELETE CASCADE, share TEXT NOT NULL, PRIMARY KEY(address,share)) WITHOUT ROWID`;
});
