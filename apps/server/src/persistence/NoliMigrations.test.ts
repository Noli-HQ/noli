import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import * as NodeSqliteClient from "@noli/shared/nodeSqliteClient";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as SqlClient from "effect/sql/SqlClient";

import * as Migrations from "./Migrations.ts";
import {
  checkDatabaseFile,
  hasPendingMigrations,
  noliMigrationManifest,
  runMigrations,
} from "./NoliMigrations.ts";

const ledger = Effect.fn("ledger")(function* (table: string) {
  const sql = yield* SqlClient.SqlClient;
  const rows = yield* sql<{ readonly migration_id: number; readonly name: string }>`
    SELECT migration_id, name FROM ${sql(table)} ORDER BY migration_id
  `;
  return rows.map((row) => [row.migration_id, row.name] as const);
});

const noliMigrations = [
  () => import("./NoliMigrations/001_UsageSettlementQueue.ts"),
  () => import("./NoliMigrations/002_DockerResources.ts"),
  () => import("./NoliMigrations/003_DockerApprovalRequests.ts"),
  () => import("./NoliMigrations/004_DockerAccess.ts"),
  () => import("./NoliMigrations/005_DockerLifecycle.ts"),
  () => import("./NoliMigrations/006_DockerImageIntermediates.ts"),
  () => import("./NoliMigrations/007_DockerHelpers.ts"),
];

/** A database as builds before the split left it: upstream's 135, then Noli's rows from 136. */
const legacyDatabase = Effect.fn("legacyDatabase")(function* (count = 7) {
  const sql = yield* SqlClient.SqlClient;
  yield* Migrations.runMigrations({ toMigrationInclusive: 135 });
  for (const [index, load] of noliMigrations.slice(0, count).entries()) {
    yield* (yield* Effect.promise(load)).default;
    yield* sql`
      INSERT INTO effect_sql_migrations (migration_id, created_at, name)
      VALUES (${136 + index}, '2026-12-19 00:00:00', ${noliMigrationManifest[index]![1]})
    `;
  }
});

const onDisk = Effect.fn("onDisk")(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const directory = yield* fs.makeTempDirectoryScoped({ prefix: "noli-migrations-" });
  const file = path.join(directory, "statev2.sqlite");
  return {
    file,
    fs,
    layer: NodeSqliteClient.layer({ filename: file }),
    copies: fs
      .readDirectory(directory)
      .pipe(Effect.map((names) => names.filter((name) => /-v\d+$/.test(name)).toSorted())),
    /** The highest upstream row a copy holds: 142 is what the previous build wrote. */
    copyHead: (name: string) =>
      ledger("effect_sql_migrations").pipe(
        Effect.map((rows) => rows.at(-1)?.[0]),
        Effect.provide(
          NodeSqliteClient.layer({ filename: path.join(directory, name), readonly: true }),
        ),
      ),
  };
});

const upstreamAfter135 = Migrations.migrationManifest.filter(([id]) => id > 135);
const COPY = "statev2.sqlite.pre-migration-v142";
const KEPT = "statev2.sqlite.upgrade-copy-v142";

/** Stops an upgrade at upstream's 144, which adds this column, after 136 to 143 committed. */
const blockUpgrade = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`ALTER TABLE scheduled_tasks ADD COLUMN send_mode TEXT`;
});
const unblockUpgrade = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`ALTER TABLE scheduled_tasks DROP COLUMN send_mode`;
});

it.layer(NodeServices.layer)("NoliMigrations", (it) => {
  it.effect("upgrades a database whose Noli rows sit on upstream's numbers", () =>
    Effect.gen(function* () {
      const { copies, copyHead, file, layer } = yield* onDisk();
      yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* legacyDatabase();
        yield* sql`INSERT INTO docker_helper_images (engine_id, image_id) VALUES ('engine', 'image')`;
      }).pipe(Effect.provide(layer));

      // Upstream's own check would refuse this file before it is ever opened.
      yield* checkDatabaseFile(file);
      yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        assert.isTrue(yield* hasPendingMigrations());
        assert.deepStrictEqual(yield* runMigrations(), [
          ...upstreamAfter135,
          ...noliMigrationManifest.slice(7),
        ]);

        assert.deepStrictEqual(
          yield* ledger("effect_sql_migrations"),
          Migrations.migrationManifest,
        );
        assert.deepStrictEqual(yield* ledger("noli_migrations"), noliMigrationManifest);
        assert.lengthOf(yield* sql`SELECT * FROM docker_helper_images`, 1);
        assert.lengthOf(
          yield* sql`SELECT * FROM noli_migrations WHERE created_at = '2026-12-19 00:00:00'`,
          7,
        );
        assert.deepStrictEqual(yield* copies, [COPY]);
        assert.strictEqual(yield* copyHead(COPY), 142);

        // A current database is only read.
        yield* sql`PRAGMA query_only = ON`;
        assert.isFalse(yield* hasPendingMigrations());
        assert.deepStrictEqual(yield* runMigrations(), []);
      }).pipe(Effect.provide(layer));
    }),
  );

  it.effect("keeps the copy the previous build can open through an interrupted upgrade", () =>
    Effect.gen(function* () {
      const { copies, copyHead, file, fs, layer } = yield* onDisk();
      yield* Effect.gen(function* () {
        yield* legacyDatabase();
        yield* blockUpgrade;
        assert.isTrue(Exit.isFailure(yield* Effect.exit(runMigrations())));
        assert.strictEqual((yield* ledger("effect_sql_migrations")).at(-1)?.[0], 143);
        assert.deepStrictEqual(yield* copies, [COPY, KEPT]);

        // An older build opened meanwhile deletes the name it knows.
        yield* fs.remove(`${file}.pre-migration-v142`);
        yield* unblockUpgrade;
        assert.deepStrictEqual(yield* runMigrations(), [
          ...Migrations.migrationManifest.filter(([id]) => id > 143),
          ...noliMigrationManifest.slice(7),
        ]);
        assert.deepStrictEqual(yield* copies, [COPY]);
        assert.strictEqual(yield* copyHead(COPY), 142);
        assert.isFalse(yield* hasPendingMigrations());
      }).pipe(Effect.provide(layer));
    }),
  );

  it.effect("copies again when the interrupted upgrade had changed nothing", () =>
    Effect.gen(function* () {
      const { copies, fs, file, layer } = yield* onDisk();
      yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* legacyDatabase();
        // Killed between the copy and the first change; the older build then kept working.
        yield* sql`
          CREATE TABLE noli_upgrade (
            from_upstream INTEGER, from_noli INTEGER, to_upstream INTEGER, to_noli INTEGER
          )
        `;
        yield* sql`INSERT INTO noli_upgrade VALUES (142, 0, ${Migrations.BUILD_MIGRATION_HEAD}, 7)`;
        yield* fs.writeFileString(`${file}.pre-migration-v142`, "stale");
        yield* sql`INSERT INTO docker_helper_images (engine_id, image_id) VALUES ('later', 'work')`;
        yield* runMigrations();
      }).pipe(Effect.provide(layer));
      assert.deepStrictEqual(yield* copies, [COPY]);
      const kept = yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        return yield* sql`SELECT * FROM docker_helper_images`;
      }).pipe(
        Effect.provide(
          NodeSqliteClient.layer({ filename: `${file}.pre-migration-v142`, readonly: true }),
        ),
      );
      assert.lengthOf(kept, 1);
    }),
  );

  it.effect("clears the record of an upgrade killed after its last migration", () =>
    Effect.gen(function* () {
      const { copies, copyHead, layer } = yield* onDisk();
      yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* legacyDatabase();
        yield* runMigrations();
        yield* sql`
          CREATE TABLE noli_upgrade (
            from_upstream INTEGER, from_noli INTEGER, to_upstream INTEGER, to_noli INTEGER
          )
        `;
        yield* sql`INSERT INTO noli_upgrade VALUES (142, 0, ${Migrations.BUILD_MIGRATION_HEAD}, 7)`;

        assert.isTrue(yield* hasPendingMigrations());
        assert.deepStrictEqual(yield* runMigrations(), []);
        assert.isFalse(yield* hasPendingMigrations());
        // The next upgrade takes its own copy; this one still holds the previous build's data.
        assert.deepStrictEqual(yield* copies, [COPY]);
        assert.strictEqual(yield* copyHead(COPY), 142);
      }).pipe(Effect.provide(layer));
    }),
  );

  it.effect(
    "upgrades past the Friends index with an unreadable thread and keeps shared rows indexed",
    () =>
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* runMigrations({ toMigrationInclusive: Migrations.BUILD_MIGRATION_HEAD });
        for (const [id, payload] of [
          ["damaged", "{"],
          ["shared", '{"guestShare":{"friendId":"friend"}}'],
        ] as const) {
          yield* sql`
          INSERT INTO orchestration_v2_projection_threads
            (thread_id, project_id, title, default_provider, runtime_mode, interaction_mode,
             created_at, updated_at, payload_json)
          VALUES (${id}, 'project', ${id}, 'codex', 'full-access', 'default',
                  '2026-01-01', '2026-01-01', ${payload})
        `;
        }
        yield* runMigrations();
        assert.deepStrictEqual(
          yield* sql`
        SELECT thread_id FROM orchestration_v2_projection_threads INDEXED BY orchestration_v2_shared_threads
        WHERE CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.guestShare.friendId') END IS NOT NULL
      `,
          [{ thread_id: "shared" }],
        );
        assert.deepStrictEqual(
          yield* sql`
        SELECT payload_json FROM orchestration_v2_projection_threads WHERE thread_id = 'damaged'
      `,
          [{ payload_json: "{" }],
        );
      }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect("upgrades a staging database with the Friends index at 165", () =>
    Effect.gen(function* () {
      const { layer, file } = yield* onDisk();
      yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* legacyDatabase();
        yield* runMigrations({ toMigrationInclusive: 164 });
        yield* (yield* Effect.promise(() => import("./NoliMigrations/008_SharedThreads.ts")))
          .default;
        yield* sql`
          INSERT INTO effect_sql_migrations (migration_id, created_at, name)
          VALUES (165, '2026-12-27 00:00:00', 'SharedThreads')
        `;
      }).pipe(Effect.provide(layer));
      yield* checkDatabaseFile(file);
      yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        assert.isTrue(yield* hasPendingMigrations());
        // Stop just after upstream took 165. Both ledger heads still have their original numbers.
        yield* sql`
          CREATE TRIGGER stop_at_166 BEFORE INSERT ON effect_sql_migrations
          WHEN NEW.migration_id = 166 BEGIN SELECT RAISE(ABORT, 'interrupted'); END
        `;
        assert.isTrue(Exit.isFailure(yield* Effect.exit(runMigrations())));
        assert.deepStrictEqual((yield* ledger("effect_sql_migrations")).at(-1), [
          165,
          "ProviderTurnUsageIndex",
        ]);
        yield* sql`DROP TRIGGER stop_at_166`;
        yield* runMigrations();
        assert.deepStrictEqual(
          yield* ledger("effect_sql_migrations"),
          Migrations.migrationManifest,
        );
        assert.deepStrictEqual(yield* ledger("noli_migrations"), noliMigrationManifest);
        assert.lengthOf(
          yield* sql`
          SELECT name FROM sqlite_schema WHERE type = 'index'
          AND name IN ('orchestration_v2_shared_threads', 'orchestration_v2_projection_provider_turns_usage_idx')
        `,
          2,
        );
        const backup = yield* ledger("effect_sql_migrations").pipe(
          Effect.provide(
            NodeSqliteClient.layer({ filename: `${file}.pre-migration-v165`, readonly: true }),
          ),
        );
        assert.deepStrictEqual(backup.at(-1), [165, "SharedThreads"]);
        assert.isFalse(yield* hasPendingMigrations());
      }).pipe(Effect.provide(layer));
    }),
  );

  it.effect("runs only what an earlier build had not", () =>
    Effect.gen(function* () {
      yield* legacyDatabase(1);
      assert.deepStrictEqual(yield* runMigrations(), [
        ...upstreamAfter135,
        ...noliMigrationManifest.slice(1),
      ]);
      assert.deepStrictEqual(yield* ledger("noli_migrations"), noliMigrationManifest);
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );

  it.effect("refuses another name on one of those numbers, and copies nothing", () =>
    Effect.gen(function* () {
      const { copies, layer } = yield* onDisk();
      yield* Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* legacyDatabase();
        yield* sql`UPDATE effect_sql_migrations SET name = 'Unknown' WHERE migration_id = 137`;
        const exit = yield* Effect.exit(runMigrations());
        assert.isTrue(Exit.isFailure(exit));
        assert.include(String(exit), "would skip 136_DropUnusedNodeAndTurnItemIndexes");
        assert.deepStrictEqual(yield* copies, []);
      }).pipe(Effect.provide(layer));
    }),
  );

  it.effect("registers every migration file", () =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const path = yield* Path.Path;
      const files = (yield* fs.readDirectory(path.join(import.meta.dirname, "NoliMigrations")))
        .flatMap((name) => {
          const match = /^(\d+)_(\w+)\.ts$/.exec(name);
          return match ? [[Number(match[1]), match[2]] as const] : [];
        })
        .toSorted(([a], [b]) => a - b);
      assert.deepStrictEqual(files, noliMigrationManifest);
    }),
  );
});
