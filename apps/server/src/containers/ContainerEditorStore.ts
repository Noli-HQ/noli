import type { ThreadId } from "@noli/contracts/baseSchemas";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";
import type * as SqlError from "effect/sql/SqlError";

/** `local`: this machine opens its own container. Else which end of a paired route this row is. */
export type ContainerEditorDirection = "outbound" | "inbound" | "local";
export type ContainerEditorKind = "vscode" | "cursor" | "ssh";

/** What a grant is for. Fixed when it is made; a second delivery has to name exactly the same. */
export interface ContainerEditorGrantIdentity {
  readonly id: string;
  readonly threadId: ThreadId;
  readonly generation: number;
  readonly controllerInstanceId: string;
  readonly targetInstanceId: string;
  readonly direction: ContainerEditorDirection;
  /** The pairing that authorized it; null for a local one. */
  readonly pairingIdentity: string | null;
  readonly editor: ContainerEditorKind;
}

/** Times are ISO 8601 in UTC with milliseconds, which sort as text. */
export interface ContainerEditorGrant extends ContainerEditorGrantIdentity {
  /** `pending` until the helper first took it. `revoked` and `expired` are final. */
  readonly state: "pending" | "active" | "revoked" | "expired";
  readonly revision: number;
  readonly issuedAt: string;
  readonly hardExpiresAt: string;
  /** When the last connection closed; null while one is open, and before the first. */
  readonly lastDisconnectedAt: string | null;
  /**
   * When it ends unless an editor connects: the first connection's window, then the grace after
   * the last one closed. Null while an editor is connected.
   */
  readonly disconnectExpiresAt: string | null;
  readonly revokedAt: string | null;
  readonly revocationReason: string | null;
  readonly updatedAt: string;
}

export const isLiveEditorGrant = (grant: Pick<ContainerEditorGrant, "state">): boolean =>
  grant.state === "pending" || grant.state === "active";

export type ContainerEditorInsert =
  | { readonly outcome: "inserted" | "duplicate"; readonly grant: ContainerEditorGrant }
  /** The id belongs to a grant for something else. */
  | { readonly outcome: "conflict" }
  /** Another live grant already opens this container for this controller. */
  | { readonly outcome: "bound"; readonly grant: ContainerEditorGrant };

/** Each write changes a live grant only, and answers it as it is now, or null when nothing changed. */
export class ContainerEditorStore extends Context.Service<
  ContainerEditorStore,
  {
    readonly insert: (
      grant: ContainerEditorGrantIdentity & {
        readonly issuedAt: string;
        readonly hardExpiresAt: string;
        readonly disconnectExpiresAt: string;
      },
    ) => Effect.Effect<ContainerEditorInsert>;
    readonly get: (id: string) => Effect.Effect<ContainerEditorGrant | null>;
    readonly listLive: (filter?: {
      readonly threadId?: ThreadId;
      readonly pairingIdentity?: string;
    }) => Effect.Effect<ReadonlyArray<ContainerEditorGrant>>;
    /** The helper took it. Answers a grant that already was active too. */
    readonly activate: (id: string, now: string) => Effect.Effect<ContainerEditorGrant | null>;
    readonly markAttached: (id: string, now: string) => Effect.Effect<ContainerEditorGrant | null>;
    /**
     * Starts the grace of a connected grant. One nobody connected with, or whose grace already
     * runs, keeps the deadline it has: this never moves one later.
     */
    readonly markDetached: (
      id: string,
      now: string,
      graceUntil: string,
    ) => Effect.Effect<ContainerEditorGrant | null>;
    /** Only the revision the caller read, only later than now, and never one past a deadline. */
    readonly renew: (input: {
      readonly id: string;
      readonly revision: number;
      readonly now: string;
      readonly hardExpiresAt: string;
      readonly disconnectExpiresAt: string | null;
    }) => Effect.Effect<ContainerEditorGrant | null>;
    readonly end: (input: {
      readonly id: string;
      readonly state: "revoked" | "expired";
      readonly reason: string;
      readonly now: string;
    }) => Effect.Effect<ContainerEditorGrant | null>;
    /** Ends every grant past a deadline and answers them. */
    readonly expireDue: (now: string) => Effect.Effect<ReadonlyArray<ContainerEditorGrant>>;
    /** The earliest deadline of any live grant, from the indexes alone. */
    readonly nextDueExpiry: () => Effect.Effect<string | null>;
    /** Forgets ended grants whose lease could no longer be valid anywhere. */
    readonly pruneEnded: (leaseEndedBefore: string) => Effect.Effect<void>;
  }
>()("noli/containers/ContainerEditorStore") {}

interface GrantRow {
  readonly id: string;
  readonly thread_id: string;
  readonly generation: number;
  readonly controller_instance_id: string;
  readonly target_instance_id: string;
  readonly direction: ContainerEditorDirection;
  readonly pairing_identity: string | null;
  readonly editor: ContainerEditorKind;
  readonly desired_state: ContainerEditorGrant["state"];
  readonly revision: number;
  readonly issued_at: string;
  readonly hard_expires_at: string;
  readonly last_disconnected_at: string | null;
  readonly disconnect_expires_at: string | null;
  readonly revoked_at: string | null;
  readonly revocation_reason: string | null;
  readonly updated_at: string;
}

const decodeGrant = (row: GrantRow): ContainerEditorGrant => ({
  id: row.id,
  threadId: row.thread_id as ThreadId,
  generation: row.generation,
  controllerInstanceId: row.controller_instance_id,
  targetInstanceId: row.target_instance_id,
  direction: row.direction,
  pairingIdentity: row.pairing_identity,
  editor: row.editor,
  state: row.desired_state,
  revision: row.revision,
  issuedAt: row.issued_at,
  hardExpiresAt: row.hard_expires_at,
  lastDisconnectedAt: row.last_disconnected_at,
  disconnectExpiresAt: row.disconnect_expires_at,
  revokedAt: row.revoked_at,
  revocationReason: row.revocation_reason,
  updatedAt: row.updated_at,
});

const sameIdentity = (a: ContainerEditorGrantIdentity, b: ContainerEditorGrantIdentity) =>
  a.threadId === b.threadId &&
  a.generation === b.generation &&
  a.controllerInstanceId === b.controllerInstanceId &&
  a.targetInstanceId === b.targetInstanceId &&
  a.direction === b.direction &&
  a.pairingIdentity === b.pairingIdentity &&
  a.editor === b.editor;

const firstGrant = (rows: ReadonlyArray<GrantRow>) =>
  rows[0] === undefined ? null : decodeGrant(rows[0]);

// Every query spells the live states as the partial indexes do, or SQLite would not use them.
const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;

  const get = Effect.fn("ContainerEditorStore.get")(function* (id: string) {
    return firstGrant(yield* sql<GrantRow>`SELECT * FROM container_editor_grants WHERE id = ${id}`);
  }, Effect.orDie);

  const insert: ContainerEditorStore["Service"]["insert"] = Effect.fn(
    "ContainerEditorStore.insert",
  )(function* (grant) {
    return yield* sql.withTransaction(
      Effect.gen(function* (): Effect.fn.Return<ContainerEditorInsert, SqlError.SqlError> {
        // No target: a taken id and a taken binding both leave the row that is there.
        const inserted = firstGrant(
          yield* sql<GrantRow>`
            INSERT INTO container_editor_grants (
              id, thread_id, generation, controller_instance_id, target_instance_id, direction,
              pairing_identity, editor, desired_state, revision, issued_at, hard_expires_at,
              last_disconnected_at, disconnect_expires_at, revoked_at, revocation_reason, updated_at
            ) VALUES (
              ${grant.id}, ${grant.threadId}, ${grant.generation}, ${grant.controllerInstanceId},
              ${grant.targetInstanceId}, ${grant.direction}, ${grant.pairingIdentity},
              ${grant.editor}, 'pending', 1, ${grant.issuedAt}, ${grant.hardExpiresAt},
              NULL, ${grant.disconnectExpiresAt}, NULL, NULL, ${grant.issuedAt}
            )
            ON CONFLICT DO NOTHING
            RETURNING *
          `,
        );
        if (inserted !== null) return { outcome: "inserted", grant: inserted };
        const existing = yield* get(grant.id);
        if (existing !== null) {
          return sameIdentity(existing, grant)
            ? { outcome: "duplicate", grant: existing }
            : { outcome: "conflict" };
        }
        const bound = firstGrant(
          yield* sql<GrantRow>`
            SELECT * FROM container_editor_grants
            WHERE controller_instance_id = ${grant.controllerInstanceId}
              AND target_instance_id = ${grant.targetInstanceId}
              AND thread_id = ${grant.threadId}
              AND desired_state IN ('pending', 'active')
          `,
        );
        return bound === null ? { outcome: "conflict" } : { outcome: "bound", grant: bound };
      }),
    );
  }, Effect.orDie);

  const listLive: ContainerEditorStore["Service"]["listLive"] = Effect.fn(
    "ContainerEditorStore.listLive",
  )(function* (filter = {}) {
    const rows =
      filter.threadId !== undefined
        ? yield* sql<GrantRow>`
            SELECT * FROM container_editor_grants
            WHERE thread_id = ${filter.threadId} AND desired_state IN ('pending', 'active')
          `
        : filter.pairingIdentity !== undefined
          ? yield* sql<GrantRow>`
              SELECT * FROM container_editor_grants
              WHERE pairing_identity = ${filter.pairingIdentity}
                AND desired_state IN ('pending', 'active')
            `
          : yield* sql<GrantRow>`
              SELECT * FROM container_editor_grants
              WHERE desired_state IN ('pending', 'active')
              ORDER BY hard_expires_at
            `;
    return rows.map(decodeGrant);
  }, Effect.orDie);

  const activate = Effect.fn("ContainerEditorStore.activate")(function* (id: string, now: string) {
    const activated = firstGrant(
      yield* sql<GrantRow>`
        UPDATE container_editor_grants
        SET desired_state = 'active', revision = revision + 1, updated_at = ${now}
        WHERE id = ${id} AND desired_state = 'pending'
        RETURNING *
      `,
    );
    if (activated !== null) return activated;
    const current = yield* get(id);
    return current !== null && isLiveEditorGrant(current) ? current : null;
  }, Effect.orDie);

  const markAttached = Effect.fn("ContainerEditorStore.markAttached")(function* (
    id: string,
    now: string,
  ) {
    return firstGrant(
      yield* sql<GrantRow>`
        UPDATE container_editor_grants
        SET last_disconnected_at = NULL,
            disconnect_expires_at = NULL,
            revision = revision + 1,
            updated_at = ${now}
        WHERE id = ${id}
          AND desired_state IN ('pending', 'active')
          AND hard_expires_at > ${now}
          AND disconnect_expires_at > ${now}
        RETURNING *
      `,
    );
  }, Effect.orDie);

  const markDetached = Effect.fn("ContainerEditorStore.markDetached")(function* (
    id: string,
    now: string,
    graceUntil: string,
  ) {
    return firstGrant(
      yield* sql<GrantRow>`
        UPDATE container_editor_grants
        SET last_disconnected_at = ${now},
            disconnect_expires_at = MIN(${graceUntil}, hard_expires_at),
            revision = revision + 1,
            updated_at = ${now}
        WHERE id = ${id}
          AND desired_state IN ('pending', 'active')
          AND disconnect_expires_at IS NULL
          AND hard_expires_at > ${now}
        RETURNING *
      `,
    );
  }, Effect.orDie);

  const renew: ContainerEditorStore["Service"]["renew"] = Effect.fn("ContainerEditorStore.renew")(
    function* (input) {
      return firstGrant(
        yield* sql<GrantRow>`
          UPDATE container_editor_grants
          SET hard_expires_at = ${input.hardExpiresAt},
              disconnect_expires_at = ${input.disconnectExpiresAt},
              revision = revision + 1,
              updated_at = ${input.now}
          WHERE id = ${input.id}
            AND revision = ${input.revision}
            AND desired_state IN ('pending', 'active')
            AND hard_expires_at > ${input.now}
            AND hard_expires_at < ${input.hardExpiresAt}
            AND (disconnect_expires_at IS NULL OR disconnect_expires_at > ${input.now})
          RETURNING *
        `,
      );
    },
    Effect.orDie,
  );

  const end: ContainerEditorStore["Service"]["end"] = Effect.fn("ContainerEditorStore.end")(
    function* (input) {
      return firstGrant(
        yield* sql<GrantRow>`
          UPDATE container_editor_grants
          SET desired_state = ${input.state},
              revoked_at = ${input.now},
              revocation_reason = ${input.reason},
              revision = revision + 1,
              updated_at = ${input.now}
          WHERE id = ${input.id} AND desired_state IN ('pending', 'active')
          RETURNING *
        `,
      );
    },
    Effect.orDie,
  );

  const expireDue = Effect.fn("ContainerEditorStore.expireDue")(function* (now: string) {
    const rows = yield* sql<GrantRow>`
      UPDATE container_editor_grants
      SET desired_state = 'expired',
          revoked_at = ${now},
          revocation_reason =
            CASE WHEN hard_expires_at <= ${now} THEN 'lease_ended' ELSE 'not_connected' END,
          revision = revision + 1,
          updated_at = ${now}
      WHERE id IN (
        SELECT id FROM container_editor_grants
        WHERE desired_state IN ('pending', 'active') AND hard_expires_at <= ${now}
        UNION ALL
        SELECT id FROM container_editor_grants
        WHERE desired_state IN ('pending', 'active')
          AND disconnect_expires_at IS NOT NULL
          AND disconnect_expires_at <= ${now}
      )
      RETURNING *
    `;
    return rows.map(decodeGrant);
  }, Effect.orDie);

  const nextDueExpiry = Effect.fn("ContainerEditorStore.nextDueExpiry")(function* () {
    const rows = yield* sql<{ readonly due: string | null }>`
      SELECT MIN(due) AS due FROM (
        SELECT * FROM (
          SELECT hard_expires_at AS due FROM container_editor_grants
          WHERE desired_state IN ('pending', 'active')
          ORDER BY hard_expires_at LIMIT 1
        )
        UNION ALL
        SELECT * FROM (
          SELECT disconnect_expires_at AS due FROM container_editor_grants
          WHERE desired_state IN ('pending', 'active') AND disconnect_expires_at IS NOT NULL
          ORDER BY disconnect_expires_at LIMIT 1
        )
      )
    `;
    return rows[0]?.due ?? null;
  }, Effect.orDie);

  const pruneEnded = Effect.fn("ContainerEditorStore.pruneEnded")(function* (
    leaseEndedBefore: string,
  ) {
    yield* sql`
      DELETE FROM container_editor_grants
      WHERE desired_state IN ('revoked', 'expired') AND hard_expires_at < ${leaseEndedBefore}
    `;
  }, Effect.orDie);

  return ContainerEditorStore.of({
    insert,
    get,
    listLive,
    activate,
    markAttached,
    markDetached,
    renew,
    end,
    expireDue,
    nextDueExpiry,
    pruneEnded,
  });
});

export const layer = Layer.effect(ContainerEditorStore, make);
