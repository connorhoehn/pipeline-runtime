// Compile-time fan-out: expand a node marked `each` into fork → one child per
// item → join.
//
// distributed-core's node types are fixed (trigger, llm, transform, condition,
// action, fork, join, approval, agent, plus custom handler types); there is no
// node that spawns steps at run time and still joins. So per-item work is
// expanded when a run is created. The expanded definition is stored on the
// run and is the truth for that run: a changed item list is a new definition
// (a refresh), never a mutation of a live run.
//
// Pure: the input definition is not mutated and the result shares no objects
// with it.

import type {
  ForkNodeData,
  JoinNodeData,
  PipelineDefinition,
  PipelineEdge,
  PipelineNode,
} from 'distributed-core/applications/pipeline';

/** One item of a fan-out list. `id` names the child steps; the rest is carried as-is. */
export interface FanOutItem {
  id: string;
  [key: string]: unknown;
}

/** Item lists by input name, the name a node's `data.each` refers to. */
export type FanOutInputs = Readonly<Record<string, readonly FanOutItem[]>>;

/** What every expanded child carries on `data.fanOut`. */
export interface FanOutChildInfo {
  /** The input list the child came from (`data.each` on the template node). */
  input: string;
  /** The template node's id. */
  nodeId: string;
  itemId: string;
  /** 0-based position of the item in the list. */
  index: number;
  /** Number of items in the list. */
  count: number;
  /** A copy of the item. */
  item: FanOutItem;
}

/** What the generated fork and join carry on `data.fanOut`. */
export interface FanOutGroupInfo {
  input: string;
  /** The template nodes expanded under this fork, in chain order. */
  nodeIds: string[];
  /** Item ids in list order; empty when the list was empty. */
  itemIds: string[];
}

export type FanOutErrorCode =
  | 'missing_input'
  | 'invalid_items'
  | 'invalid_item_id'
  | 'duplicate_item_id'
  | 'unsupported_node'
  | 'unsupported_edge'
  | 'id_collision';

/** Thrown when a definition or item list cannot be expanded. Nothing is returned partly expanded. */
export class FanOutError extends Error {
  readonly code: FanOutErrorCode;
  constructor(message: string, code: FanOutErrorCode) {
    super(message);
    this.name = 'FanOutError';
    this.code = code;
  }
}

/** Item ids: 1–64 characters of letters, digits, `_` and `-`, starting with a letter or digit. */
export const FAN_OUT_ITEM_ID = /^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/;

/** The id of the child of `nodeId` for `itemId`: `nodeId[itemId]`. */
export const fanOutChildId = (nodeId: string, itemId: string): string => `${nodeId}[${itemId}]`;

/** Split a child id back into its template node id and item id; `null` for any other id. */
export function parseFanOutChildId(id: string): { nodeId: string; itemId: string } | null {
  const m = /^(.+)\[([A-Za-z0-9][A-Za-z0-9_-]{0,63})\]$/.exec(id);
  return m ? { nodeId: m[1], itemId: m[2] } : null;
}

/** Id of the fork generated in front of a chain headed by `headId`. */
export const fanOutForkId = (headId: string): string => `${headId}-each-fork`;
/** Id of the join generated after a chain ending at `tailId`. */
export const fanOutJoinId = (tailId: string): string => `${tailId}-each-join`;

/**
 * Check an item list: an array of objects whose `id`s match
 * {@link FAN_OUT_ITEM_ID} and are unique. Returns the list unchanged; throws
 * {@link FanOutError} otherwise.
 */
export function validateFanOutItems(items: unknown, input = 'items'): readonly FanOutItem[] {
  if (!Array.isArray(items)) throw new FanOutError(`Fan-out input "${input}" must be a list`, 'invalid_items');
  const seen = new Set<string>();
  items.forEach((item, i) => {
    if (!item || typeof item !== 'object' || Array.isArray(item))
      throw new FanOutError(`Fan-out input "${input}" item ${i} must be an object with an id`, 'invalid_items');
    const id = (item as { id?: unknown }).id;
    if (typeof id !== 'string' || !FAN_OUT_ITEM_ID.test(id))
      throw new FanOutError(
        `Fan-out input "${input}" item ${i} has id ${JSON.stringify(id)}; ids are 1-64 letters, digits, "_" or "-"`,
        'invalid_item_id',
      );
    if (seen.has(id))
      throw new FanOutError(`Fan-out input "${input}" lists item "${id}" more than once`, 'duplicate_item_id');
    seen.add(id);
  });
  return items as FanOutItem[];
}

/** Node types that cannot be expanded: structural nodes, and conditions (a false branch would leave the join waiting). */
const UNEXPANDABLE = new Set(['trigger', 'fork', 'join', 'condition']);

const eachOf = (n: PipelineNode): string | undefined => {
  const v = (n.data as { each?: unknown }).each;
  return typeof v === 'string' ? v : undefined;
};

const clone = <T>(v: T): T => (v === undefined ? v : (JSON.parse(JSON.stringify(v)) as T));

const defaultHandle = (n: PipelineNode): string => (n.data.type === 'approval' ? 'approved' : 'out');

/**
 * Expand every node whose `data.each` names an input in `inputs`.
 *
 * - A node marked `each: "<input>"` becomes `fork → <node>[<itemId>] … → join`,
 *   one child per item, ids from {@link fanOutChildId}. Children keep the
 *   node's type and data (without `each`) and add `data.fanOut`
 *   ({@link FanOutChildInfo}), so a handler reads its item from there.
 * - Consecutive marked nodes over the same input (A's only successor is B and
 *   B's only predecessor is A) form one chain: each item gets its own
 *   `A[i] → B[i]` path under one fork and one join, so item 1 can reach B
 *   while item 2 is still in A.
 * - The fork is `<head>-each-fork`, the join `<tail>-each-join`
 *   (`mode: 'all'`, `mergeStrategy: 'deep-merge'`). Edges into the head now
 *   enter the fork; edges out of the tail now leave the join on `out`.
 * - **Zero items:** the fork and join are kept and wired straight to each
 *   other, so the run passes through with no child steps. The definition's
 *   shape around the group is the same whatever the count.
 * - Ids are deterministic: the same definition and items give the same
 *   output, and an item keeps its child ids when others are added or removed.
 *
 * Refused with {@link FanOutError}: a marked node whose input is missing or
 * invalid (see {@link validateFanOutItems}); marking a trigger, fork, join or
 * condition node; `error` edges, or edges on more than one handle, leaving a
 * marked node; a generated id that is already a node id.
 *
 * A definition with no marked node comes back as an unchanged copy.
 */
export function expandEach(definition: PipelineDefinition, inputs: FanOutInputs): PipelineDefinition {
  const nodes = definition.nodes;
  const edges = definition.edges;
  const byId = new Map(nodes.map((n) => [n.id, n]));
  const outgoing = (id: string) => edges.filter((e) => e.source === id);
  const incoming = (id: string) => edges.filter((e) => e.target === id);

  // Validate marks and inputs first.
  const marked = nodes.filter((n) => eachOf(n) !== undefined);
  if (!marked.length) return clone(definition);
  const lists = new Map<string, readonly FanOutItem[]>();
  for (const n of marked) {
    const input = eachOf(n)!;
    if (UNEXPANDABLE.has(n.data.type) || UNEXPANDABLE.has(n.type))
      throw new FanOutError(`Step "${n.id}" is a ${n.data.type} node and cannot fan out`, 'unsupported_node');
    if (!lists.has(input)) {
      if (!Object.prototype.hasOwnProperty.call(inputs, input))
        throw new FanOutError(`Step "${n.id}" fans out over "${input}", which was not supplied`, 'missing_input');
      lists.set(input, validateFanOutItems(inputs[input], input));
    }
    const out = outgoing(n.id);
    if (out.some((e) => e.sourceHandle === 'error'))
      throw new FanOutError(`Step "${n.id}" fans out and has an error edge; route errors after the join`, 'unsupported_edge');
    if (new Set(out.map((e) => e.sourceHandle)).size > 1)
      throw new FanOutError(
        `Step "${n.id}" fans out and branches on its outcome; only one outgoing handle is allowed`,
        'unsupported_edge',
      );
  }

  // Group marked nodes into chains.
  const markedIds = new Set(marked.map((n) => n.id));
  const next = (id: string): string | undefined => {
    const out = outgoing(id);
    const targets = new Set(out.map((e) => e.target));
    if (out.length !== 1 || targets.size !== 1) return undefined;
    const t = out[0].target;
    return markedIds.has(t) && eachOf(byId.get(t)!) === eachOf(byId.get(id)!) && incoming(t).length === 1 && t !== id
      ? t
      : undefined;
  };
  const hasChainPred = new Set<string>();
  for (const n of marked) {
    const t = next(n.id);
    if (t) hasChainPred.add(t);
  }
  const chains: string[][] = [];
  const inChain = new Set<string>();
  for (const n of marked) {
    if (hasChainPred.has(n.id)) continue;
    const chain = [n.id];
    inChain.add(n.id);
    for (let t = next(n.id); t && !inChain.has(t); t = next(t)) {
      chain.push(t);
      inChain.add(t);
    }
    chains.push(chain);
  }
  // A cycle of marked nodes has no head; expand what is left one node at a time.
  for (const n of marked) if (!inChain.has(n.id)) chains.push([n.id]);

  // Build the output.
  const taken = new Set(nodes.map((n) => n.id));
  const claim = (id: string) => {
    if (taken.has(id)) throw new FanOutError(`Fan-out would create step "${id}", which already exists`, 'id_collision');
    taken.add(id);
    return id;
  };
  const replaced = new Map<string, PipelineNode[]>(); // head id → generated nodes
  const removed = new Set<string>();
  const newEdges: PipelineEdge[] = [];
  const edgeIds = new Set(edges.map((e) => e.id));
  const addEdge = (source: string, sourceHandle: string, target: string, targetHandle = 'in') => {
    let id = `e-${source}-${target}`;
    for (let k = 2; edgeIds.has(id); k++) id = `e-${source}-${target}-${k}`;
    edgeIds.add(id);
    newEdges.push({ id, source, sourceHandle, target, targetHandle });
  };
  const rewired = new Map<string, { target?: string; source?: string; sourceHandle?: string }>(); // original edge id → new end

  for (const chain of chains) {
    const head = byId.get(chain[0])!;
    const tail = byId.get(chain[chain.length - 1])!;
    const input = eachOf(head)!;
    const items = lists.get(input)!;
    const group: FanOutGroupInfo = { input, nodeIds: [...chain], itemIds: items.map((i) => i.id) };
    const forkId = claim(fanOutForkId(head.id));
    const joinId = claim(fanOutJoinId(tail.id));
    const generated: PipelineNode[] = [];
    generated.push({
      id: forkId,
      type: 'fork',
      position: { x: head.position.x - 120, y: head.position.y },
      data: {
        type: 'fork',
        branchCount: Math.max(1, items.length),
        ...(items.length ? { branchLabels: items.map((i) => i.id) } : {}),
        fanOut: clone(group),
      } as ForkNodeData,
    });
    items.forEach((item, index) => {
      chain.forEach((nodeId, k) => {
        const tpl = byId.get(nodeId)!;
        const data = clone(tpl.data) as unknown as Record<string, unknown>;
        delete data.each;
        const info: FanOutChildInfo = { input, nodeId, itemId: item.id, index, count: items.length, item: clone(item) };
        data.fanOut = info;
        const id = claim(fanOutChildId(nodeId, item.id));
        generated.push({
          id,
          type: tpl.type,
          position: { x: tpl.position.x, y: tpl.position.y + index * 120 },
          data: data as unknown as PipelineNode['data'],
        });
        if (k === 0) addEdge(forkId, `branch-${index}`, id);
        else {
          const prev = byId.get(chain[k - 1])!;
          const handle = outgoing(prev.id)[0].sourceHandle;
          addEdge(fanOutChildId(prev.id, item.id), handle, id);
        }
        if (k === chain.length - 1) {
          const handle = outgoing(tpl.id)[0]?.sourceHandle ?? defaultHandle(tpl);
          addEdge(id, handle, joinId, `in-${index}`);
        }
      });
    });
    if (!items.length) addEdge(forkId, 'branch-0', joinId, 'in-0');
    generated.push({
      id: joinId,
      type: 'join',
      position: { x: tail.position.x + 120, y: tail.position.y },
      data: { type: 'join', mode: 'all', mergeStrategy: 'deep-merge', fanOut: clone(group) } as JoinNodeData,
    });
    replaced.set(head.id, generated);
    for (const id of chain) removed.add(id);
    for (const e of incoming(head.id)) rewired.set(e.id, { ...rewired.get(e.id), target: forkId });
    for (const e of outgoing(tail.id)) rewired.set(e.id, { ...rewired.get(e.id), source: joinId, sourceHandle: 'out' });
  }

  const outNodes: PipelineNode[] = [];
  for (const n of nodes) {
    if (replaced.has(n.id)) outNodes.push(...replaced.get(n.id)!);
    else if (!removed.has(n.id)) outNodes.push(clone(n));
  }
  // Original edges first, in their order: kept, rewired (re-id'd to the
  // `e-<source>-<target>` convention when that id is free), or dropped when
  // they ran inside a chain.
  const finalEdges: PipelineEdge[] = [];
  for (const e of edges) {
    const r = rewired.get(e.id);
    const source = r?.source ?? e.source;
    const target = r?.target ?? e.target;
    if (removed.has(source) || removed.has(target)) continue;
    if (!r) {
      finalEdges.push(clone(e));
      continue;
    }
    let id = `e-${source}-${target}`;
    if (edgeIds.has(id)) id = e.id;
    else edgeIds.add(id);
    finalEdges.push({ ...clone(e), id, source, target, sourceHandle: r.sourceHandle ?? e.sourceHandle });
  }

  return { ...clone(definition), nodes: outNodes, edges: [...finalEdges, ...newEdges] };
}
