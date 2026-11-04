// The RunStore contract against both stores, plus JsonFileRunStore's file rules.

import { mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import * as path from 'node:path';
import { InMemoryRunStore, JsonFileRunStore, runStoreContract, sampleRunRecord } from '../../src/durable';

describe('InMemoryRunStore satisfies the RunStore contract', () => {
  for (const c of runStoreContract(() => ({ store: new InMemoryRunStore() }))) it(c.name, c.run);
});

describe('JsonFileRunStore satisfies the RunStore contract', () => {
  for (const c of runStoreContract(async () => {
    const dir = await mkdtemp(path.join(tmpdir(), 'runstore-'));
    const file = path.join(dir, 'runs.json');
    const harness = {
      store: await JsonFileRunStore.open(file),
      reopen: async () => {
        await harness.store.close?.();
        return JsonFileRunStore.open(file);
      },
      cleanup: () => rm(dir, { recursive: true, force: true }),
    };
    return harness;
  }))
    it(c.name, c.run);
});

describe('JsonFileRunStore', () => {
  let dir: string;
  beforeEach(async () => {
    dir = await mkdtemp(path.join(tmpdir(), 'runstore-'));
  });
  afterEach(() => rm(dir, { recursive: true, force: true }));

  it('is single-writer: a second open is refused until the first closes', async () => {
    const file = path.join(dir, 'nested', 'runs.json');
    const a = await JsonFileRunStore.open(file);
    await expect(JsonFileRunStore.open(file)).rejects.toThrow(/locked by process/);
    await a.close();
    await a.close(); // idempotent
    const b = await JsonFileRunStore.open(file);
    await b.close();
  });

  it('takes over a stale or unreadable lock, and a live one only with force', async () => {
    const file = path.join(dir, 'runs.json');
    await writeFile(`${file}.lock`, JSON.stringify({ pid: 2 ** 22 + 12345 }));
    const a = await JsonFileRunStore.open(file);
    await a.close();
    await writeFile(`${file}.lock`, 'garbage');
    const b = await JsonFileRunStore.open(file);
    const c = await JsonFileRunStore.open(file, { force: true });
    await c.close();
    await b.close();
  });

  it('writes atomically and leaves no temp files', async () => {
    const file = path.join(dir, 'runs.json');
    const s = await JsonFileRunStore.open(file);
    await s.transact('r1', 'c1', () => sampleRunRecord('r1'));
    const data = JSON.parse(await readFile(file, 'utf8'));
    expect(data.schema).toBe('pipeline-runtime/durable-runs@1');
    expect(data.runs.map((r: { id: string }) => r.id)).toEqual(['r1']);
    expect(data.commands).toEqual([['c1', 'r1']]);
    expect((await readdir(dir)).sort()).toEqual(['runs.json', 'runs.json.lock']);
    await s.close();
    expect(await readdir(dir)).toEqual(['runs.json']);
  });

  it('refuses a file that is not a run store, and releases the lock', async () => {
    const file = path.join(dir, 'runs.json');
    await writeFile(file, JSON.stringify({ hello: 'world' }));
    await expect(JsonFileRunStore.open(file)).rejects.toThrow(/is not a/);
    expect(await readdir(dir)).toEqual(['runs.json']);
  });

  it('rolls back memory when the write fails', async () => {
    const file = path.join(dir, 'runs.json');
    const s = await JsonFileRunStore.open(file);
    await s.transact('r1', 'c1', () => sampleRunRecord('r1'));
    await rm(dir, { recursive: true, force: true }); // the next write cannot land
    await expect(s.transact('r2', 'c2', () => sampleRunRecord('r2'))).rejects.toThrow();
    await expect(s.transact('r1', 'c3', (cur) => ({ ...cur!, runSeq: 9 }))).rejects.toThrow();
    expect(await s.get('r2')).toBeNull();
    expect((await s.get('r1'))?.runSeq).toBe(0);
    expect(await s.commandRun('c2')).toBeUndefined();
    await s.close();
  });

  it('forgets the oldest command ids past its limit', async () => {
    const s = new InMemoryRunStore({ commandLimit: 2 });
    await s.transact('r1', 'c1', () => sampleRunRecord('r1'));
    await s.transact('r1', 'c2', () => null);
    await s.transact('r1', 'c3', () => null);
    expect(await s.commandRun('c1')).toBeUndefined();
    expect(await s.commandRun('c3')).toBe('r1');
    await s.close();
    await expect(s.transact('r1', 'c4', () => null)).rejects.toThrow(/closed/);
    await expect(s.claim('r1', 'x', 1)).rejects.toThrow(/closed/);
  });
});
