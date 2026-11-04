// A framework-agnostic contract suite for RunStore implementations.
//
//   for (const c of runStoreContract(async () => ({ store: new MyStore() })))
//     it(c.name, c.run);
//
// Each case builds a fresh store from the factory, asserts with node:assert,
// and calls the harness's `cleanup` when done. A harness with `reopen` also
// gets the durability cases (state survives closing and reopening).

import { strict as assert } from 'node:assert';
import type { RunStore } from './store';
import type { DurableRunRecord } from './types';

export interface RunStoreHarness {
  store: RunStore;
  /** Close `store` and open a new one over the same storage. */
  reopen?: () => Promise<RunStore>;
  cleanup?: () => Promise<void>;
}

export interface RunStoreContractCase {
  name: string;
  run: () => Promise<void>;
}

/** A minimal valid record for contract tests. */
export function sampleRunRecord(id: string, over: Partial<DurableRunRecord> = {}): DurableRunRecord {
  const at = '2026-01-01T00:00:00.000Z';
  return {
    id,
    pipelineId: 'p',
    status: 'pending',
    startedAt: at,
    updatedAt: at,
    replays: 0,
    epoch: 1,
    runSeq: 0,
    revision: 1,
    definition: {
      id: 'p',
      name: 'p',
      version: 1,
      status: 'published',
      nodes: [],
      edges: [],
      createdAt: at,
      updatedAt: at,
      createdBy: 'test',
    },
    steps: {},
    checkpoint: null,
    ...over,
  };
}

const create = (store: RunStore, id: string, commandId: string, over: Partial<DurableRunRecord> = {}) =>
  store.transact(id, commandId, (cur) => {
    assert.equal(cur, null);
    return sampleRunRecord(id, over);
  });

export function runStoreContract(
  factory: () => RunStoreHarness | Promise<RunStoreHarness>,
): RunStoreContractCase[] {
  const withStore = (fn: (h: RunStoreHarness) => Promise<void>) => async () => {
    const h = await factory();
    try {
      await fn(h);
    } finally {
      await h.store.close?.().catch(() => {});
      await h.cleanup?.();
    }
  };
  const cases: RunStoreContractCase[] = [
    {
      name: 'get returns null for an unknown run',
      run: withStore(async ({ store }) => {
        assert.equal(await store.get('nope'), null);
      }),
    },
    {
      name: 'transact creates a record and passes a commit time',
      run: withStore(async ({ store }) => {
        let at = '';
        const res = await store.transact('r1', 'c1', (cur, ctx) => {
          at = ctx.at;
          assert.equal(cur, null);
          return sampleRunRecord('r1');
        });
        assert.equal(res.duplicate, false);
        assert.equal(res.changed, true);
        assert.equal(res.record?.id, 'r1');
        assert.ok(Number.isFinite(Date.parse(at)));
        assert.equal((await store.get('r1'))?.id, 'r1');
      }),
    },
    {
      name: 'a repeated command id is a duplicate and does not run again',
      run: withStore(async ({ store }) => {
        await create(store, 'r1', 'c1');
        let calls = 0;
        const res = await store.transact('r1', 'c1', () => {
          calls++;
          return null;
        });
        assert.equal(calls, 0);
        assert.equal(res.duplicate, true);
        assert.equal(res.record?.id, 'r1');
      }),
    },
    {
      name: 'a duplicate under another run id returns the run it was applied to',
      run: withStore(async ({ store }) => {
        await create(store, 'r1', 'start-1');
        const res = await store.transact('r2', 'start-1', () => sampleRunRecord('r2'));
        assert.equal(res.duplicate, true);
        assert.equal(res.record?.id, 'r1');
        assert.equal(await store.get('r2'), null);
        assert.equal(await store.commandRun('start-1'), 'r1');
        assert.equal(await store.commandRun('never'), undefined);
      }),
    },
    {
      name: 'returning null writes nothing but consumes the command id',
      run: withStore(async ({ store }) => {
        await create(store, 'r1', 'c1');
        const res = await store.transact('r1', 'c2', () => null);
        assert.equal(res.changed, false);
        assert.equal(res.record?.revision, 1);
        assert.equal((await store.transact('r1', 'c2', () => null)).duplicate, true);
      }),
    },
    {
      name: 'a throwing mutation writes nothing and does not consume the command id',
      run: withStore(async ({ store }) => {
        await create(store, 'r1', 'c1');
        await assert.rejects(
          store.transact('r1', 'c2', () => {
            throw new Error('refused');
          }),
          /refused/,
        );
        const res = await store.transact('r1', 'c2', (cur) => ({ ...cur!, revision: 2 }));
        assert.equal(res.duplicate, false);
        assert.equal(res.record?.revision, 2);
      }),
    },
    {
      name: 'a mutation may not return a different run',
      run: withStore(async ({ store }) => {
        await assert.rejects(store.transact('r1', 'c1', () => sampleRunRecord('other')));
        assert.equal(await store.get('r1'), null);
        assert.equal(await store.get('other'), null);
      }),
    },
    {
      name: 'reads are copies: mutating them does not change the store',
      run: withStore(async ({ store }) => {
        await create(store, 'r1', 'c1');
        const a = await store.get('r1');
        a!.status = 'failed';
        a!.steps.x = { status: 'pending', replay: 0 };
        const b = await store.get('r1');
        assert.equal(b?.status, 'pending');
        assert.deepEqual(b?.steps, {});
        let seen: DurableRunRecord | null = null;
        await store.transact('r1', 'c2', (cur) => {
          seen = cur;
          return null;
        });
        seen!.status = 'failed';
        assert.equal((await store.get('r1'))?.status, 'pending');
      }),
    },
    {
      name: 'concurrent transactions are serialized',
      run: withStore(async ({ store }) => {
        await create(store, 'r1', 'c0');
        await Promise.all(
          Array.from({ length: 20 }, (_, i) =>
            store.transact('r1', `inc-${i}`, async (cur) => {
              await new Promise((r) => setImmediate(r));
              return { ...cur!, runSeq: cur!.runSeq + 1 };
            }),
          ),
        );
        assert.equal((await store.get('r1'))?.runSeq, 20);
      }),
    },
    {
      name: 'list filters by pipeline, status and meta; listByStatus by status',
      run: withStore(async ({ store }) => {
        await create(store, 'a', 'ca', { status: 'running', meta: { workId: 'w1' }, startedAt: '2026-01-01T00:00:02.000Z' });
        await create(store, 'b', 'cb', { status: 'failed', meta: { workId: 'w1' }, startedAt: '2026-01-01T00:00:01.000Z' });
        await create(store, 'c', 'cc', { status: 'running', pipelineId: 'q', meta: { workId: 'w2' } });
        const ids = (rs: DurableRunRecord[]) => rs.map((r) => r.id);
        assert.deepEqual(ids(await store.list()), ['c', 'b', 'a']);
        assert.deepEqual(ids(await store.list({ pipelineId: 'p' })), ['b', 'a']);
        assert.deepEqual(ids(await store.list({ meta: { workId: 'w1' }, statuses: ['running'] })), ['a']);
        assert.deepEqual(ids(await store.listByStatus(['running'])), ['c', 'a']);
        assert.deepEqual(ids(await store.listByStatus([])), []);
      }),
    },
    {
      name: 'claim is compare-and-set on the epoch',
      run: withStore(async ({ store }) => {
        await create(store, 'r1', 'c1');
        assert.equal(await store.claim('r1', 'node-a', 2), null);
        assert.equal(await store.claim('missing', 'node-a', 1), null);
        const claimed = await store.claim('r1', 'node-a', 1);
        assert.equal(claimed?.epoch, 2);
        assert.equal(claimed?.owner, 'node-a');
        assert.equal(claimed?.revision, 2);
        assert.equal(await store.claim('r1', 'node-b', 1), null);
        const [x, y] = await Promise.all([store.claim('r1', 'x', 2), store.claim('r1', 'y', 2)]);
        assert.equal([x, y].filter(Boolean).length, 1);
        assert.equal((await store.get('r1'))?.epoch, 3);
      }),
    },
  ];
  cases.push({
    name: 'state survives close and reopen (durable stores)',
    run: withStore(async (h) => {
      if (!h.reopen) return;
      await create(h.store, 'r1', 'c1', { status: 'running' });
      await h.store.transact('r1', 'c2', (cur) => ({ ...cur!, runSeq: 7 }));
      const again = await h.reopen();
      h.store = again;
      assert.equal((await again.get('r1'))?.runSeq, 7);
      assert.equal((await again.transact('r1', 'c2', () => null)).duplicate, true);
      assert.equal(await again.commandRun('c1'), 'r1');
    }),
  });
  return cases;
}
