// RunStore: where durable run records live. Two implementations share one
// in-memory core: InMemoryRunStore (tests, ephemeral hosts) and
// JsonFileRunStore (one JSON file, single writer, atomic replace).

import { promises as fs, constants as fsConstants } from 'node:fs';
import * as path from 'node:path';
import { clone } from './fold';
import type { DurableRunRecord, DurableRunStatus } from './types';

/** Filter for `RunStore.list`. Every given field must match. */
export interface RunFilter {
  pipelineId?: string;
  statuses?: readonly DurableRunStatus[];
  /** Shallow equality on `record.meta[key]`. */
  meta?: Record<string, unknown>;
}

export interface TransactContext {
  /** The commit time; use it for every timestamp the mutation writes. */
  at: string;
}

/**
 * Receives a private copy of the current record (or `null`) and returns the
 * record to write, or `null`/`undefined` to write nothing. Throwing aborts
 * the transaction and does not consume the command id.
 */
export type RunMutation = (
  current: DurableRunRecord | null,
  ctx: TransactContext,
) => DurableRunRecord | null | undefined | Promise<DurableRunRecord | null | undefined>;

export interface TransactResult {
  /** The record after the transaction (a copy). */
  record: DurableRunRecord | null;
  /** The command id had already been applied; nothing ran. */
  duplicate: boolean;
  /** A record was written. */
  changed: boolean;
}

export interface RunStore {
  get(id: string): Promise<DurableRunRecord | null>;
  /** Records matching `filter`, oldest start first. */
  list(filter?: RunFilter): Promise<DurableRunRecord[]>;
  listByStatus(statuses: readonly DurableRunStatus[]): Promise<DurableRunRecord[]>;
  /**
   * Apply `mutate` to run `runId` once per `commandId`. A repeated command id
   * returns the record of the run it was applied to with `duplicate: true`
   * (that run may differ from `runId`, so a retried start finds its run).
   * Transactions are serialized; `mutate` must not call the store.
   */
  transact(runId: string, commandId: string, mutate: RunMutation): Promise<TransactResult>;
  /** The run a command id was applied to, if it is remembered. */
  commandRun(commandId: string): Promise<string | undefined>;
  /**
   * Compare-and-set ownership: when the run's `epoch` equals `expectedEpoch`,
   * bump it, set `owner`, and return the claimed record; otherwise `null`.
   */
  claim(runId: string, owner: string, expectedEpoch: number): Promise<DurableRunRecord | null>;
  close?(): Promise<void>;
}

export interface MemoryRunStoreOptions {
  /** How many command ids to remember (oldest forgotten first). Default 10000. */
  commandLimit?: number;
  /** Clock; default `() => new Date()`. */
  now?: () => Date;
}

const matches = (r: DurableRunRecord, f: RunFilter = {}): boolean =>
  (f.pipelineId === undefined || r.pipelineId === f.pipelineId) &&
  (!f.statuses || f.statuses.includes(r.status)) &&
  (!f.meta || Object.entries(f.meta).every(([k, v]) => r.meta?.[k] === v));

/**
 * The shared core: records and remembered command ids in memory, every
 * write serialized and handed to `persist` before it becomes visible.
 */
abstract class MemoryBackedRunStore implements RunStore {
  protected runs = new Map<string, DurableRunRecord>();
  protected commands = new Map<string, string>();
  private queue: Promise<unknown> = Promise.resolve();
  protected readonly commandLimit: number;
  protected readonly now: () => Date;
  protected closed = false;

  constructor(opts: MemoryRunStoreOptions = {}) {
    this.commandLimit = opts.commandLimit ?? 10_000;
    this.now = opts.now ?? (() => new Date());
  }

  /** Make the given state durable; throwing rolls the write back. */
  protected abstract persist(): Promise<void>;

  private serial<T>(fn: () => Promise<T>): Promise<T> {
    const next = this.queue.then(fn, fn);
    this.queue = next.catch(() => {});
    return next;
  }
  private assertOpen() {
    if (this.closed) throw new Error('RunStore is closed');
  }

  async get(id: string) {
    const r = this.runs.get(id);
    return r ? clone(r) : null;
  }
  async list(filter?: RunFilter) {
    return [...this.runs.values()]
      .filter((r) => matches(r, filter))
      .sort((a, b) => a.startedAt.localeCompare(b.startedAt))
      .map(clone);
  }
  listByStatus(statuses: readonly DurableRunStatus[]) {
    return this.list({ statuses });
  }
  async commandRun(commandId: string) {
    return this.commands.get(commandId);
  }

  private async write(runId: string, next: DurableRunRecord | null, commandId?: string) {
    const prevRun = this.runs.get(runId);
    const prevCommands = commandId ? new Map(this.commands) : null;
    if (next) this.runs.set(runId, clone(next));
    if (commandId) {
      this.commands.set(commandId, runId);
      while (this.commands.size > this.commandLimit) this.commands.delete(this.commands.keys().next().value!);
    }
    try {
      await this.persist();
    } catch (error) {
      if (prevRun) this.runs.set(runId, prevRun);
      else this.runs.delete(runId);
      if (prevCommands) this.commands = prevCommands;
      throw error;
    }
  }

  transact(runId: string, commandId: string, mutate: RunMutation): Promise<TransactResult> {
    return this.serial(async () => {
      this.assertOpen();
      const applied = this.commands.get(commandId);
      if (applied !== undefined) {
        const r = this.runs.get(applied);
        return { record: r ? clone(r) : null, duplicate: true, changed: false };
      }
      const current = this.runs.get(runId);
      const next = await mutate(current ? clone(current) : null, { at: this.now().toISOString() });
      if (next && next.id !== runId) throw new Error(`transact(${runId}) returned record ${next.id}`);
      await this.write(runId, next ?? null, commandId);
      const r = this.runs.get(runId);
      return { record: r ? clone(r) : null, duplicate: false, changed: !!next };
    });
  }

  claim(runId: string, owner: string, expectedEpoch: number) {
    return this.serial(async () => {
      this.assertOpen();
      const current = this.runs.get(runId);
      if (!current || current.epoch !== expectedEpoch) return null;
      const next = clone(current);
      next.epoch = expectedEpoch + 1;
      next.owner = owner;
      next.revision++;
      next.updatedAt = this.now().toISOString();
      await this.write(runId, next);
      return clone(next);
    });
  }

  async close() {
    await this.serial(async () => {
      this.closed = true;
    });
  }
}

/** Records in process memory. Nothing survives the process. */
export class InMemoryRunStore extends MemoryBackedRunStore {
  protected async persist() {}
}

export interface JsonFileRunStoreOptions extends MemoryRunStoreOptions {
  /**
   * Take over a lock file left by a live process (including this one). Only
   * for a caller that knows the previous writer is gone. Default false; a
   * lock whose process no longer exists is always taken over.
   */
  force?: boolean;
}

const FILE_SCHEMA = 'pipeline-runtime/durable-runs@1';

interface FileShape {
  schema: typeof FILE_SCHEMA;
  runs: DurableRunRecord[];
  commands: Array<[string, string]>;
}

const alive = (pid: number): boolean => {
  try {
    process.kill(pid, 0);
    return true;
  } catch (error) {
    return (error as NodeJS.ErrnoException).code === 'EPERM';
  }
};

/**
 * Every record in one JSON file. Single writer: `open()` takes
 * `<file>.lock` (holding the pid) and refuses while another live process —
 * or another open store in this one — holds it. Each write replaces the file
 * atomically (temp file, fsync, rename), so a crash leaves the old or the new
 * file, never a torn one. Reads are served from memory.
 */
export class JsonFileRunStore extends MemoryBackedRunStore {
  readonly file: string;
  readonly lockFile: string;
  private writes = 0;

  private constructor(file: string, opts: JsonFileRunStoreOptions) {
    super(opts);
    this.file = path.resolve(file);
    this.lockFile = `${this.file}.lock`;
  }

  /** Open (creating if absent) the store at `file`. */
  static async open(file: string, opts: JsonFileRunStoreOptions = {}): Promise<JsonFileRunStore> {
    const store = new JsonFileRunStore(file, opts);
    await fs.mkdir(path.dirname(store.file), { recursive: true });
    await store.lock(!!opts.force);
    try {
      await store.load();
    } catch (error) {
      await fs.rm(store.lockFile, { force: true });
      throw error;
    }
    return store;
  }

  private async lock(force: boolean) {
    const body = JSON.stringify({ pid: process.pid, at: new Date().toISOString() });
    for (let attempt = 0; attempt < 2; attempt++) {
      try {
        await fs.writeFile(this.lockFile, body, { flag: 'wx' });
        return;
      } catch (error) {
        if ((error as NodeJS.ErrnoException).code !== 'EEXIST') throw error;
        let pid = NaN;
        try {
          pid = Number(JSON.parse(await fs.readFile(this.lockFile, 'utf8')).pid);
        } catch {
          /* unreadable lock: treat as stale */
        }
        if (!force && Number.isInteger(pid) && alive(pid))
          throw new Error(`${this.file} is locked by process ${pid}`);
        await fs.rm(this.lockFile, { force: true });
      }
    }
    throw new Error(`Could not lock ${this.file}`);
  }

  private async load() {
    let text: string;
    try {
      text = await fs.readFile(this.file, 'utf8');
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === 'ENOENT') return;
      throw error;
    }
    const data = JSON.parse(text) as FileShape;
    if (data?.schema !== FILE_SCHEMA || !Array.isArray(data.runs) || !Array.isArray(data.commands))
      throw new Error(`${this.file} is not a ${FILE_SCHEMA} file`);
    this.runs = new Map(data.runs.map((r) => [r.id, r]));
    this.commands = new Map(data.commands);
  }

  protected async persist() {
    const data: FileShape = {
      schema: FILE_SCHEMA,
      runs: [...this.runs.values()],
      commands: [...this.commands.entries()],
    };
    const tmp = `${this.file}.${process.pid}.${++this.writes}.tmp`;
    const handle = await fs.open(tmp, fsConstants.O_CREAT | fsConstants.O_WRONLY | fsConstants.O_TRUNC);
    try {
      await handle.writeFile(JSON.stringify(data));
      await handle.sync();
    } finally {
      await handle.close();
    }
    try {
      await fs.rename(tmp, this.file);
    } catch (error) {
      await fs.rm(tmp, { force: true });
      throw error;
    }
  }

  /** Flush pending writes and release the lock. Idempotent. */
  async close() {
    if (this.closed) return;
    await super.close();
    await fs.rm(this.lockFile, { force: true });
  }
}
