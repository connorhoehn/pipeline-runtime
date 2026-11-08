// expandEach: compile-time fan-out into fork → children → join.

import type { PipelineDefinition, PipelineNode } from 'distributed-core/applications/pipeline';
import {
  expandEach,
  fanOutChildId,
  FanOutError,
  parseFanOutChildId,
  validateFanOutItems,
  type FanOutChildInfo,
} from '../../src/compile';
import { definition, edge, gate, trigger, work } from '../durable/helpers';

const each = (n: PipelineNode, input: string): PipelineNode =>
  ({ ...n, data: { ...n.data, each: input } }) as unknown as PipelineNode;

/** trigger → plan → build(each shots) → edit */
const shotPipeline = () =>
  definition(
    'shots',
    [trigger, work('plan'), each(work('build'), 'shots'), work('edit')],
    [edge('trigger', 'plan'), edge('plan', 'build'), edge('build', 'edit')],
  );

const shots = (...ids: string[]) => ids.map((id) => ({ id, title: `Shot ${id}` }));
const ids = (d: PipelineDefinition) => d.nodes.map((n) => n.id);
const links = (d: PipelineDefinition) =>
  d.edges.map((e) => `${e.source}:${e.sourceHandle}->${e.target}:${e.targetHandle}`);
const node = (d: PipelineDefinition, id: string) => d.nodes.find((n) => n.id === id)!;
const code = (fn: () => unknown) => {
  try {
    fn();
  } catch (e) {
    expect(e).toBeInstanceOf(FanOutError);
    return (e as FanOutError).code;
  }
  throw new Error('expected a FanOutError');
};

describe('expandEach', () => {
  it('three items: fork → build[s1|s2|s3] → join, children carry their item', () => {
    const d = expandEach(shotPipeline(), { shots: shots('s1', 's2', 's3') });
    expect(ids(d)).toEqual([
      'trigger',
      'plan',
      'build-each-fork',
      'build[s1]',
      'build[s2]',
      'build[s3]',
      'build-each-join',
      'edit',
    ]);
    expect(links(d)).toEqual([
      'trigger:out->plan:in',
      'plan:out->build-each-fork:in',
      'build-each-join:out->edit:in',
      'build-each-fork:branch-0->build[s1]:in',
      'build[s1]:out->build-each-join:in-0',
      'build-each-fork:branch-1->build[s2]:in',
      'build[s2]:out->build-each-join:in-1',
      'build-each-fork:branch-2->build[s3]:in',
      'build[s3]:out->build-each-join:in-2',
    ]);
    expect(new Set(d.edges.map((e) => e.id)).size).toBe(d.edges.length);
    expect(d.edges.find((e) => e.target === 'build-each-fork')?.id).toBe('e-plan-build-each-fork');
    expect(node(d, 'build-each-fork').data).toMatchObject({
      type: 'fork',
      branchCount: 3,
      branchLabels: ['s1', 's2', 's3'],
      fanOut: { input: 'shots', nodeIds: ['build'], itemIds: ['s1', 's2', 's3'] },
    });
    expect(node(d, 'build-each-join').data).toMatchObject({ type: 'join', mode: 'all', mergeStrategy: 'deep-merge' });
    const child = node(d, 'build[s2]');
    expect(child.type).toBe('test:work');
    expect((child.data as { each?: string }).each).toBeUndefined();
    expect((child.data as unknown as { fanOut: FanOutChildInfo }).fanOut).toEqual({
      input: 'shots',
      nodeId: 'build',
      itemId: 's2',
      index: 1,
      count: 3,
      item: { id: 's2', title: 'Shot s2' },
    });
  });

  it('one item: still a fork and a join around one child', () => {
    const d = expandEach(shotPipeline(), { shots: shots('only') });
    expect(ids(d)).toEqual(['trigger', 'plan', 'build-each-fork', 'build[only]', 'build-each-join', 'edit']);
    expect(node(d, 'build-each-fork').data).toMatchObject({ branchCount: 1 });
  });

  it('zero items: the fork wires straight to the join and the run passes through', () => {
    const d = expandEach(shotPipeline(), { shots: [] });
    expect(ids(d)).toEqual(['trigger', 'plan', 'build-each-fork', 'build-each-join', 'edit']);
    expect(links(d)).toContain('build-each-fork:branch-0->build-each-join:in-0');
    expect(node(d, 'build-each-fork').data).toMatchObject({ branchCount: 1, fanOut: { itemIds: [] } });
  });

  it('ids are stable: same input, same output; an item keeps its ids when others change', () => {
    const a = expandEach(shotPipeline(), { shots: shots('s1', 's2', 's3') });
    expect(expandEach(shotPipeline(), { shots: shots('s1', 's2', 's3') })).toEqual(a);
    const b = expandEach(shotPipeline(), { shots: shots('s0', 's2') });
    expect(ids(b)).toContain('build[s2]');
    expect(ids(b)).not.toContain('build[s1]');
  });

  it('does not mutate its input, and a definition with no mark comes back as an equal copy', () => {
    const src = shotPipeline();
    const before = JSON.parse(JSON.stringify(src));
    expandEach(src, { shots: shots('s1') });
    expect(src).toEqual(before);
    const plain = definition('plain', [trigger, work('a')], [edge('trigger', 'a')]);
    const out = expandEach(plain, {});
    expect(out).toEqual(plain);
    expect(out).not.toBe(plain);
  });

  it('consecutive steps over the same input become one chain per item', () => {
    const d = expandEach(
      definition(
        'chain',
        [trigger, each(work('build'), 'shots'), each(gate('check'), 'shots'), each(work('preview'), 'shots'), work('edit')],
        [edge('trigger', 'build'), edge('build', 'check'), edge('check', 'preview', 'approved'), edge('preview', 'edit')],
      ),
      { shots: shots('a', 'b') },
    );
    expect(ids(d)).toEqual([
      'trigger',
      'build-each-fork',
      'build[a]',
      'check[a]',
      'preview[a]',
      'build[b]',
      'check[b]',
      'preview[b]',
      'preview-each-join',
      'edit',
    ]);
    expect(links(d)).toEqual(
      expect.arrayContaining([
        'build[a]:out->check[a]:in',
        'check[b]:approved->preview[b]:in',
        'preview[a]:out->preview-each-join:in-0',
        'preview[b]:out->preview-each-join:in-1',
        'preview-each-join:out->edit:in',
      ]),
    );
    expect(node(d, 'preview-each-join').data).toMatchObject({ fanOut: { nodeIds: ['build', 'check', 'preview'] } });
  });

  it('feeds an existing join on the target handle the tail had', () => {
    const d = expandEach(
      definition(
        'into-join',
        [
          trigger,
          { id: 'f', type: 'fork', position: { x: 0, y: 0 }, data: { type: 'fork', branchCount: 2 } },
          each(work('build'), 'shots'),
          work('sound'),
          { id: 'j', type: 'join', position: { x: 0, y: 0 }, data: { type: 'join', mode: 'all', mergeStrategy: 'deep-merge' } },
        ],
        [
          edge('trigger', 'f'),
          edge('f', 'build', 'branch-0'),
          edge('f', 'sound', 'branch-1'),
          edge('build', 'j', 'out', 'in-0'),
          edge('sound', 'j', 'out', 'in-1'),
        ],
      ),
      { shots: shots('x') },
    );
    expect(links(d)).toEqual(
      expect.arrayContaining(['f:branch-0->build-each-fork:in', 'build-each-join:out->j:in-0', 'sound:out->j:in-1']),
    );
  });

  it('refuses duplicate, invalid or missing items', () => {
    expect(code(() => expandEach(shotPipeline(), { shots: shots('s1', 's1') }))).toBe('duplicate_item_id');
    for (const bad of ['', 'has space', 'a[b]', 'x:1', '-lead', 'é', 'a'.repeat(65)])
      expect(code(() => expandEach(shotPipeline(), { shots: [{ id: bad }] }))).toBe('invalid_item_id');
    expect(code(() => expandEach(shotPipeline(), { shots: [{ id: 3 } as never] }))).toBe('invalid_item_id');
    expect(code(() => expandEach(shotPipeline(), { shots: ['s1'] as never }))).toBe('invalid_items');
    expect(code(() => expandEach(shotPipeline(), { shots: 's1' as never }))).toBe('invalid_items');
    expect(code(() => expandEach(shotPipeline(), {}))).toBe('missing_input');
    expect(validateFanOutItems(shots('A_1', 'b-2', '3'))).toHaveLength(3);
  });

  it('refuses shapes it cannot expand safely', () => {
    const cond: PipelineNode = {
      id: 'c',
      type: 'condition',
      position: { x: 0, y: 0 },
      data: { type: 'condition', expression: 'context.ok === true', each: 'shots' } as never,
    };
    expect(code(() => expandEach(definition('c', [trigger, cond], [edge('trigger', 'c')]), { shots: [] }))).toBe(
      'unsupported_node',
    );
    const branching = definition(
      'b',
      [trigger, each(gate('g'), 'shots'), work('yes'), work('no')],
      [edge('trigger', 'g'), edge('g', 'yes', 'approved'), edge('g', 'no', 'rejected')],
    );
    expect(code(() => expandEach(branching, { shots: [] }))).toBe('unsupported_edge');
    const errorEdge = definition(
      'e',
      [trigger, each(work('a'), 'shots'), work('oops')],
      [edge('trigger', 'a'), edge('a', 'oops', 'error')],
    );
    expect(code(() => expandEach(errorEdge, { shots: [] }))).toBe('unsupported_edge');
    const clash = definition(
      'clash',
      [trigger, each(work('a'), 'shots'), work('a[s1]')],
      [edge('trigger', 'a'), edge('a', 'a[s1]')],
    );
    expect(code(() => expandEach(clash, { shots: shots('s1') }))).toBe('id_collision');
  });
});

describe('child ids', () => {
  it('round-trips through parseFanOutChildId', () => {
    expect(fanOutChildId('build', 's1')).toBe('build[s1]');
    expect(parseFanOutChildId('build[s1]')).toEqual({ nodeId: 'build', itemId: 's1' });
    expect(parseFanOutChildId('build')).toBeNull();
    expect(parseFanOutChildId('build-each-fork')).toBeNull();
  });
});
