// SqliteRunStore: run records in a SQLite file shared with the host's other
// tables (distributed-core's SqliteGraphStore keeps `graph_` tables; this
// store keeps `run_` tables), so a run transition and the host's graph
// writes can be one commit.

import { clone } from './fold';
import type { RunFilter, RunMutation, RunStore, TransactResult } from './store';
import type { DurableRunRecord, DurableRunStatus } from './types';

/** The subset of a `node:sqlite` statement this store uses. */
export interface SqliteRunStoreStatement {
  run(...params: Array<string | number | null>): unknown;
  get(...params: Array<string | number | null>): unknown;
  all(...params: Array<string | number | null>): unknown[];
}

/**
 * The handle the store needs. distributed-core's `SqliteHandle`
 * (`distributed-core/persistence/sqlite`, >= 0.52.0) satisfies it; the store
 * depends only on this shape.
 *
 * `transaction(fn)` must run `fn` inside `BEGIN ... COMMIT` and, when a
 * transaction is already open in the caller's async context, join it (under
 * a savepoint) instead of starting another, so the joined writes commit or
 * roll back with the outer transaction.
 */
export interface SqliteRunStoreHandle {
  readonly db: {
    exec(sql: string): void;
    prepare(sql: string): SqliteRunStoreStatement;
  };
  readonly readOnly: boolean;
  readonly path?: string;
  inTransaction(): boolean;
  transaction<T>(fn: () => T | Promise<T>): Promise<T>;
}

export interface SqliteRunStoreOptions {
  /** Clock; default `() => new Date()`. */
  now?: () => Date;
}

/** Schema id kept in `run_meta`. */
export const SQLITE_RUN_SCHEMA = 'pipeline-runtime/durable-runs-sqlite@1';

const DDL = `
CREATE TABLE IF NOT EXISTS run_meta (
  key   TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS run_records (
  id          TEXT PRIMARY KEY,
  pipeline_id TEXT NOT NULL,
  status      TEXT NOT NULL,
  started_at  TEXT NOT NULL,
  record      TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS run_records_status ON run_records (status);
CREATE INDEX IF NOT EXISTS run_records_pipeline ON run_records (pipeline_id);
CREATE TABLE IF NOT EXISTS run_commands (
  command_id TEXT PRIMARY KEY,
  run_id     TEXT NOT NULL
);
`;

const matchesMeta = (r: DurableRunRecord, meta?: Record<string, unknown>): boolean =>
  !meta || Object.entries(meta).every(([k, v]) => r.meta?.[k] === v);

/**
 * Every record in `run_` tables of an open SQLite handle. Unlike
 * `JsonFileRunStore` it keeps every command id (no `commandLimit`) and reads
 * from the file, not from memory.
 *
 * Writes (`transact`, `claim`) go through `handle.transaction`. Called while
 * the host has a transaction open on the same handle (in the same async
 * context), they join it: the run transition and the host's writes commit or
 * roll back together. Otherwise each write is its own transaction. The
 * handle serializes transactions, so concurrent writes never interleave.
 *
 * Reads made inside an open transaction see its uncommitted rows (one
 * connection). The store does not own the handle: `close()` stops the store
 * and leaves the handle open for the host to close.
 */
export class SqliteRunStore implements RunStore {
  readonly handle: SqliteRunStoreHandle;
  private readonly now: () => Date;
  private closed = false;
  private tables: boolean;

  constructor(handle: SqliteRunStoreHandle, opts: SqliteRunStoreOptions = {}) {
    this.handle = handle;
    this.now = opts.now ?? (() => new Date());
    if (handle.readOnly) {
      this.tables = this.hasTables();
    } else {
      handle.db.exec(DDL);
      handle.db.prepare('INSERT OR IGNORE INTO run_meta (key, value) VALUES (?, ?)').run('schema', SQLITE_RUN_SCHEMA);
      this.tables = true;
    }
    if (this.tables) {
      const row = handle.db.prepare('SELECT value FROM run_meta WHERE key = ?').get('schema') as
        | { value: string }
        | undefined;
      if (row && row.value !== SQLITE_RUN_SCHEMA)
        throw new Error(`${handle.path ?? 'database'} has run schema ${row.value}, expected ${SQLITE_RUN_SCHEMA}`);
    }
  }

  /** True when this store's writes would join a transaction open in the caller's async context. */
  get inTransaction(): boolean {
    return this.handle.inTransaction();
  }

  private hasTables(): boolean {
    return !!this.handle.db
      .prepare("SELECT 1 AS ok FROM sqlite_master WHERE type = 'table' AND name = 'run_records'")
      .get();
  }

  private assertOpen() {
    if (this.closed) throw new Error('RunStore is closed');
  }

  private assertWritable(op: string) {
    this.assertOpen();
    if (this.handle.readOnly) throw new Error(`${op} refused: ${this.handle.path ?? 'database'} is open read-only`);
  }

  private read(id: string): DurableRunRecord | null {
    if (!this.tables) return null;
    const row = this.handle.db.prepare('SELECT record FROM run_records WHERE id = ?').get(id) as
      | { record: string }
      | undefined;
    return row ? (JSON.parse(row.record) as DurableRunRecord) : null;
  }

  private put(r: DurableRunRecord) {
    this.handle.db
      .prepare(
        `INSERT INTO run_records (id, pipeline_id, status, started_at, record) VALUES (?, ?, ?, ?, ?)
         ON CONFLICT (id) DO UPDATE SET pipeline_id = excluded.pipeline_id, status = excluded.status,
           started_at = excluded.started_at, record = excluded.record`,
      )
      .run(r.id, r.pipelineId, r.status, r.startedAt, JSON.stringify(r));
  }

  async get(id: string): Promise<DurableRunRecord | null> {
    this.assertOpen();
    return this.read(id);
  }

  async list(filter: RunFilter = {}): Promise<DurableRunRecord[]> {
    this.assertOpen();
    if (!this.tables || filter.statuses?.length === 0) return [];
    const where: string[] = [];
    const params: string[] = [];
    if (filter.pipelineId !== undefined) {
      where.push('pipeline_id = ?');
      params.push(filter.pipelineId);
    }
    if (filter.statuses) {
      where.push(`status IN (${filter.statuses.map(() => '?').join(', ')})`);
      params.push(...filter.statuses);
    }
    const rows = this.handle.db
      .prepare(
        `SELECT record FROM run_records ${where.length ? `WHERE ${where.join(' AND ')}` : ''} ORDER BY started_at, rowid`,
      )
      .all(...params) as Array<{ record: string }>;
    // Array.from, not rows.map: the rows array comes from node:sqlite's realm,
    // and callers in another realm (a jest sandbox) compare prototypes.
    return Array.from(rows, (row) => JSON.parse(row.record) as DurableRunRecord).filter((r) =>
      matchesMeta(r, filter.meta),
    );
  }

  listByStatus(statuses: readonly DurableRunStatus[]): Promise<DurableRunRecord[]> {
    return this.list({ statuses });
  }

  async commandRun(commandId: string): Promise<string | undefined> {
    this.assertOpen();
    if (!this.tables) return undefined;
    const row = this.handle.db.prepare('SELECT run_id FROM run_commands WHERE command_id = ?').get(commandId) as
      | { run_id: string }
      | undefined;
    return row?.run_id;
  }

  async transact(runId: string, commandId: string, mutate: RunMutation): Promise<TransactResult> {
    this.assertWritable('transact');
    return this.handle.transaction(async () => {
      this.assertOpen();
      const applied = this.handle.db
        .prepare('SELECT run_id FROM run_commands WHERE command_id = ?')
        .get(commandId) as { run_id: string } | undefined;
      if (applied) return { record: this.read(applied.run_id), duplicate: true, changed: false };
      const next = await mutate(this.read(runId), { at: this.now().toISOString() });
      if (next && next.id !== runId) throw new Error(`transact(${runId}) returned record ${next.id}`);
      if (next) this.put(clone(next));
      this.handle.db.prepare('INSERT INTO run_commands (command_id, run_id) VALUES (?, ?)').run(commandId, runId);
      return { record: this.read(runId), duplicate: false, changed: !!next };
    });
  }

  async claim(runId: string, owner: string, expectedEpoch: number): Promise<DurableRunRecord | null> {
    this.assertWritable('claim');
    return this.handle.transaction(() => {
      this.assertOpen();
      const current = this.read(runId);
      if (!current || current.epoch !== expectedEpoch) return null;
      current.epoch = expectedEpoch + 1;
      current.owner = owner;
      current.revision++;
      current.updatedAt = this.now().toISOString();
      this.put(current);
      return clone(current);
    });
  }

  /** Stop the store. The handle stays open; its owner closes it. Idempotent. */
  async close(): Promise<void> {
    this.closed = true;
  }
}
