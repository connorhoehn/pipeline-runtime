// SqliteRunStore against distributed-core's real G1 handle
// (`distributed-core/persistence/sqlite`, >= 0.52.0): the RunStore contract,
// joining the host's ambient transaction, reopening, and read-only refusal.

import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import * as path from 'node:path';
import { openSqlite, type SqliteHandle } from 'distributed-core/persistence/sqlite';
import { SqliteRunStore, runStoreContract, sampleRunRecord, type SqliteRunStoreHandle } from '../../src/durable';

// Compile-time check: the G1 handle satisfies the store's structural interface.
const asStoreHandle = (h: SqliteHandle): SqliteRunStoreHandle => h;

describe('SqliteRunStore satisfies the RunStore contract', () => {
  for (const c of runStoreContract(async () => {
    const dir = await mkdtemp(path.join(tmpdir(), 'sqlite-runstore-'));
    const file = path.join(dir, 'graph.sqlite');
    let handle = openSqlite(file);
    const harness = {
      store: new SqliteRunStore(asStoreHandle(handle)),
      reopen: async () => {
        await harness.store.close?.();
        handle.close();
        handle = openSqlite(file);
        return new SqliteRunStore(handle);
      },
      cleanup: async () => {
        handle.close();
        await rm(dir, { recursive: true, force: true });
      },
    };
    return harness;
  }))
    it(c.name, c.run);
});

describe('SqliteRunStore', () => {
  let dir: string;
  let file: string;
  let handle: SqliteHandle;
  let store: SqliteRunStore;

  // A host table standing in for SqliteGraphStore's `graph_` tables.
  const hostWrite = (id: string) => handle.db.prepare('INSERT INTO graph_nodes (id) VALUES (?)').run(id);
  const hostRows = () => (handle.db.prepare('SELECT id FROM graph_nodes ORDER BY id').all() as Array<{ id: string }>).map((r) => r.id);
  const start = (id: string, commandId: string) => store.transact(id, commandId, () => sampleRunRecord(id));

  beforeEach(async () => {
    dir = await mkdtemp(path.join(tmpdir(), 'sqlite-runstore-'));
    file = path.join(dir, 'graph.sqlite');
    handle = openSqlite(file);
    handle.db.exec('CREATE TABLE graph_nodes (id TEXT PRIMARY KEY)');
    store = new SqliteRunStore(handle);
  });
  afterEach(async () => {
    if (handle.isOpen) handle.close();
    await rm(dir, { recursive: true, force: true });
  });

  it('keeps its rows in run_ tables beside the host tables', () => {
    const tables = (handle.db.prepare("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name").all() as Array<{ name: string }>).map((t) => t.name);
    expect(tables).toEqual(['graph_nodes', 'run_commands', 'run_meta', 'run_records']);
  });

  describe('joins the ambient transaction', () => {
    it('a host write and a run transition inside one transaction both commit', async () => {
      await handle.transaction(async () => {
        hostWrite('artifact-1');
        expect(store.inTransaction).toBe(true);
        await start('r1', 'c1');
        await store.transact('r1', 'c2', (cur) => ({ ...cur!, status: 'running' }));
      });
      expect(store.inTransaction).toBe(false);
      expect(hostRows()).toEqual(['artifact-1']);
      expect((await store.get('r1'))?.status).toBe('running');
      expect(await store.commandRun('c2')).toBe('r1');
    });

    it('both roll back when the callback throws after the run transition', async () => {
      await start('r1', 'c1');
      await expect(
        handle.transaction(async () => {
          hostWrite('artifact-1');
          await store.transact('r1', 'c2', (cur) => ({ ...cur!, status: 'completed' }));
          await store.claim('r1', 'node-a', 1);
          throw new Error('host refused');
        }),
      ).rejects.toThrow('host refused');
      expect(hostRows()).toEqual([]);
      const r = await store.get('r1');
      expect(r?.status).toBe('pending');
      expect(r?.epoch).toBe(1);
      expect(await store.commandRun('c2')).toBeUndefined();
      // The command id was not consumed: it applies now.
      expect((await store.transact('r1', 'c2', (cur) => ({ ...cur!, status: 'completed' }))).duplicate).toBe(false);
    });

    it('both roll back when the run mutation throws and the host does not catch it', async () => {
      await expect(
        handle.transaction(async () => {
          hostWrite('artifact-1');
          await store.transact('r1', 'c1', () => {
            throw new Error('mutation refused');
          });
        }),
      ).rejects.toThrow('mutation refused');
      expect(hostRows()).toEqual([]);
      expect(await store.get('r1')).toBeNull();
    });

    it('outside a host transaction each write commits on its own', async () => {
      await start('r1', 'c1');
      await expect(store.transact('r1', 'c2', () => sampleRunRecord('other'))).rejects.toThrow();
      expect(await store.commandRun('c1')).toBe('r1');
      expect(await store.commandRun('c2')).toBeUndefined();
    });
  });

  it('reopening the file keeps runs and command ids', async () => {
    await start('r1', 'c1');
    await store.transact('r1', 'c2', (cur) => ({ ...cur!, status: 'running', runSeq: 3, meta: { workId: 'w1' } }));
    await store.close();
    handle.close();
    handle = openSqlite(file);
    const again = new SqliteRunStore(handle);
    expect((await again.get('r1'))?.runSeq).toBe(3);
    expect((await again.list({ meta: { workId: 'w1' } })).map((r) => r.id)).toEqual(['r1']);
    expect((await again.transact('r1', 'c2', () => null)).duplicate).toBe(true);
  });

  it('a read-only handle reads but refuses writes', async () => {
    await start('r1', 'c1');
    handle.close();
    handle = openSqlite(file, { mode: 'read-only' });
    const ro = new SqliteRunStore(handle);
    expect((await ro.get('r1'))?.id).toBe('r1');
    expect((await ro.listByStatus(['pending'])).length).toBe(1);
    await expect(ro.transact('r1', 'c2', (cur) => cur)).rejects.toThrow(/read-only/);
    await expect(ro.claim('r1', 'node-a', 1)).rejects.toThrow(/read-only/);
  });

  it('a read-only handle over a file without run tables reads as empty', async () => {
    const other = path.join(dir, 'empty.sqlite');
    openSqlite(other).close();
    const ro = openSqlite(other, { mode: 'read-only' });
    try {
      const s = new SqliteRunStore(ro);
      expect(await s.get('r1')).toBeNull();
      expect(await s.list()).toEqual([]);
      expect(await s.commandRun('c1')).toBeUndefined();
    } finally {
      ro.close();
    }
  });

  it('refuses a file with a different run schema', () => {
    handle.db.prepare("UPDATE run_meta SET value = 'other@9' WHERE key = 'schema'").run();
    expect(() => new SqliteRunStore(handle)).toThrow(/run schema other@9/);
  });

  it('close stops the store but leaves the handle open', async () => {
    await store.close();
    await expect(store.get('r1')).rejects.toThrow(/closed/);
    expect(handle.isOpen).toBe(true);
  });
});
