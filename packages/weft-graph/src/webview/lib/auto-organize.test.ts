import { describe, it, expect } from 'vitest';
import { autoOrganize } from './auto-organize';
import { expandedContainerMinPx } from './constants/container-layout';
import { ERROR_PORT } from '../../protocol';

const node = (id: string, extra: Record<string, unknown> = {}) => ({
  id,
  nodeType: 'Text',
  label: null,
  config: {},
  position: { x: 0, y: 0 },
  inputs: [{ name: 'value', type: 'String' }],
  outputs: [{ name: 'value', type: 'String' }],
  features: {},
  ...extra,
});

describe('autoOrganize', () => {
  it('a _should_flow wire is a real dependency: the gated node lands downstream', async () => {
    const nodes = [node('gate'), node('gated')] as any;
    const edges = [
      { id: 'e1', source: 'gate', target: 'gated', sourceHandle: 'value', targetHandle: '_should_flow' },
    ] as any;
    const { positions } = await autoOrganize(nodes, edges);
    const gate = positions.get('gate')!;
    const gated = positions.get('gated')!;
    // Right of the gate's whole box, not beside or above it (the default
    // node width is 280): the wire was fed to ELK, so it layered them.
    expect(gated.x).toBeGreaterThan(gate.x + 280);
  });

  it('an _error wire is a real dependency: the handler lands downstream', async () => {
    const withError = (id: string) => node(id, {
      outputs: [{ name: 'value', type: 'String' }, { name: ERROR_PORT, type: 'String' }],
    });
    const nodes = [withError('risky'), withError('handler')] as any;
    const edges = [
      { id: 'e1', source: 'risky', target: 'handler', sourceHandle: ERROR_PORT, targetHandle: '_should_flow' },
    ] as any;
    const { positions } = await autoOrganize(nodes, edges);
    expect(positions.get('handler')!.x).toBeGreaterThan(positions.get('risky')!.x + 280);
  });

  it('without the wire the two nodes are unrelated components, stacked in bands', async () => {
    const nodes = [node('gate'), node('gated')] as any;
    const { positions } = await autoOrganize(nodes, []);
    const gate = positions.get('gate')!;
    const gated = positions.get('gated')!;
    // Each root component gets its own horizontal band, sharing the left edge.
    expect(Math.abs(gated.x - gate.x)).toBeLessThan(5);
    expect(gated.y).toBeGreaterThan(gate.y);
  });
});

describe('satellites and side paths', () => {
	it('a single-consumer feeder parks under its consumer instead of layer zero', async () => {
		// provider -> llm <- upstream ; provider has no inputs and feeds only
		// the llm's wire-only hookup input.
		const llmNode = {
			...node('llm'),
			inputs: [
				{ name: 'value', type: 'String' },
				{ name: 'provider', portType: 'LlmProvider', accepts: ['wire'] },
			],
		};
		const nodes = [node('upstream'), llmNode, node('provider')] as any;
		const edges = [
			{ id: 'e1', source: 'upstream', target: 'llm', sourceHandle: 'value', targetHandle: 'value' },
			{ id: 'e2', source: 'provider', target: 'llm', sourceHandle: 'value', targetHandle: 'provider' },
		] as any;
		const { positions } = await autoOrganize(nodes, edges);
		const llm = positions.get('llm')!;
		const provider = positions.get('provider')!;
		// Boxed with its consumer: directly to its left, not in the
		// graph-wide first layer with a wire across the canvas.
		expect(provider.x).toBeLessThan(llm.x);
		expect(Math.abs(provider.y - llm.y)).toBeLessThan(300);
	});

	it('a path joined to another only by plumbing gets its own band below', async () => {
		// access feeds main1 and side1 through Access ports; the two chains
		// share nothing else, so they stack instead of interleaving.
		const withAccess = (id: string) => ({
			...node(id),
			inputs: [{ name: 'value', type: 'String' }, { name: 'account', portType: 'Access' }],
		});
		const nodes = [
			node('access'), withAccess('main1'), node('main2'),
			withAccess('side1'), node('side2'),
		] as any;
		const edges = [
			{ id: 'p1', source: 'access', target: 'main1', sourceHandle: 'value', targetHandle: 'account' },
			{ id: 'p2', source: 'access', target: 'side1', sourceHandle: 'value', targetHandle: 'account' },
			{ id: 'm', source: 'main1', target: 'main2', sourceHandle: 'value', targetHandle: 'value' },
			{ id: 's', source: 'side1', target: 'side2', sourceHandle: 'value', targetHandle: 'value' },
		] as any;
		const { positions } = await autoOrganize(nodes, edges);
		const mainBottom = Math.max(positions.get('main1')!.y, positions.get('main2')!.y);
		expect(positions.get('side1')!.y).toBeGreaterThan(mainBottom);
		expect(positions.get('side2')!.y).toBeGreaterThan(mainBottom);
		// The shared access node is boxed beside its earliest consumer,
		// in the main band, above the side band.
		expect(positions.get('access')!.x).toBeLessThan(positions.get('main1')!.x);
		expect(positions.get('access')!.y).toBeLessThan(positions.get('side1')!.y);
	});
});

describe('moon parking picks the majority path', () => {
	const withAccess = (id: string) => ({
		...node(id),
		inputs: [{ name: 'value', type: 'String' }, { name: 'account', portType: 'Access' }],
	});
	it('a source shared by one main user and two side users parks with the side path', async () => {
		const nodes = [
			node('access'), withAccess('main1'), node('main2'),
			withAccess('side1'), withAccess('side2'),
		] as any;
		const edges = [
			{ id: 'p1', source: 'access', target: 'main1', sourceHandle: 'value', targetHandle: 'account' },
			{ id: 'p2', source: 'access', target: 'side1', sourceHandle: 'value', targetHandle: 'account' },
			{ id: 'p3', source: 'access', target: 'side2', sourceHandle: 'value', targetHandle: 'account' },
			{ id: 'm', source: 'main1', target: 'main2', sourceHandle: 'value', targetHandle: 'value' },
			{ id: 's', source: 'side1', target: 'side2', sourceHandle: 'value', targetHandle: 'value' },
		] as any;
		const { positions } = await autoOrganize(nodes, edges);
		// Boxed beside side1 (earliest consumer of the two-consumer path):
		// directly to its left, and level with it, not up with the main flow.
		// Which path sits above the other is ELK's call (fewest crossings);
		// source order does not decide it.
		expect(positions.get('access')!.x).toBeLessThan(positions.get('side1')!.x);
		const side1 = positions.get('side1')!;
		const access = positions.get('access')!;
		expect(Math.abs(access.y - side1.y)).toBeLessThan(120);
	});
});

describe('simplified view', () => {
	it('group padding shrinks to the slim simplified chrome', async () => {
		// One group holding one child. Builder groups reserve room for the
		// header plus per-port label rows; simplified groups draw a slim
		// header and bare dots, so the box must come out tighter.
		const group = { ...node('g'), nodeType: 'Group', config: { expanded: true } };
		const child = { ...node('g.child'), parentId: 'g' };
		const sizes = new Map([['g.child', { width: 96, height: 96 }]]);
		const builder = await autoOrganize([group, child] as any, [], sizes);
		const simplified = await autoOrganize([group, child] as any, [], sizes, undefined, true);
		const b = builder.groupSizes.get('g')!;
		const s = simplified.groupSizes.get('g')!;
		expect(s.width).toBeLessThan(b.width);
		expect(s.height).toBeLessThan(b.height);
	});
});

describe('a size a person chose for a group', () => {
	it('is a floor: the group comes out at least that big, and the box beside it is placed clear of it', async () => {
		// One group holding one small child, and a node wired after it.
		// Fitted to its child the group is far smaller than 900x700.
		const group = { ...node('g'), nodeType: 'Group', config: { expanded: true } };
		const child = { ...node('g.child'), parentId: 'g' };
		const after = node('after');
		const edges = [{ id: 'e1', source: 'g', target: 'after', sourceHandle: 'value', targetHandle: 'value' }];
		const sizes = new Map([['g.child', { width: 200, height: 100 }], ['after', { width: 200, height: 100 }]]);
		const fitted = await autoOrganize([group, child, after] as any, edges as any, sizes);
		expect(fitted.groupSizes.get('g')!.width).toBeLessThan(900);
		const chosen = new Map([['g', { width: 900, height: 700 }]]);
		const kept = await autoOrganize([group, child, after] as any, edges as any, sizes, undefined, false, undefined, chosen);
		const g = kept.groupSizes.get('g')!;
		expect(g.width).toBeGreaterThanOrEqual(900);
		expect(g.height).toBeGreaterThanOrEqual(700);
		const gAt = kept.positions.get('g')!;
		const afterAt = kept.positions.get('after')!;
		const clear = afterAt.x >= gAt.x + g.width || afterAt.x + 200 <= gAt.x || afterAt.y >= gAt.y + g.height || afterAt.y + 100 <= gAt.y;
		expect(clear).toBe(true);
	});
});

describe('a container is never smaller than the box it draws', () => {
	it('a one-square simplified loop comes out at the renderer floor exactly', async () => {
		// The engine's floor and the renderer's floor are one value
		// (expandedContainerMinPx). They used to differ: the engine wrapped
		// one square in its slim padding while the container's CSS floored
		// at the builder's 250x200, so the drawn loop spilled past the
		// parent box the engine had sized around the smaller number.
		const loop = { ...node('l'), nodeType: 'Loop', config: { expanded: true } };
		const child = { ...node('l.row'), parentId: 'l' };
		const sizes = new Map([['l.row', { width: 96, height: 96 }]]);
		const { groupSizes } = await autoOrganize([loop, child] as any, [], sizes, undefined, true);
		const drawn = expandedContainerMinPx(true);
		const got = groupSizes.get('l')!;
		expect(got.width).toBeGreaterThanOrEqual(drawn.w);
		expect(got.height).toBeGreaterThanOrEqual(drawn.h);
		// And not padded beyond the square plus the slim chrome either: the
		// floor is exactly the padding around one square.
		expect(got.height).toBe(drawn.h);
	});

	it('the builder floor is the container CSS floor', () => {
		expect(expandedContainerMinPx(false)).toEqual({ w: 250, h: 200 });
	});
});
