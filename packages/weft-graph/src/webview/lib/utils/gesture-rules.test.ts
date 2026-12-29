// The rules every gesture keeps, checked on random pictures and random
// events rather than on examples. A small model of the editor stands
// around the pure functions: a program (nested groups and loops, nodes,
// annotations), a saved layout, what is known of each saved text
// (`PictureMemory`), boxes that grow and shrink by themselves, boxes that
// arrive from the text, and `settle`, which draws the way the editor does
// (the reorganised picture when there is one, else the saved places) and
// looks at the result until nothing is left to do. The layout engine is
// stood in for by a small deterministic one: what matters here is that
// its picture depends on the boxes and their sizes only.
//
// The rules:
//   1. What is on screen before a gesture is on screen after it, but for
//      the gesture.
//   2. One undo takes a gesture back: the saved places, and the picture.
//   3. A gesture that changed nothing saves nothing.
//   4. Only boxes of the program are saved, and none is drawn out of its
//      container.
//   5. When a box is another size than the saved places were made for, or
//      has no saved place, a reorganised picture is drawn. When every box
//      is back at the size they were made for, the saved places are.
//   6. A gesture that changes a box's size (a fold, a resize) saves the
//      view reorganised around it.
//   7. A size is saved only for a box a person resized, it changes only
//      when they resize it again, and an open group is drawn at least
//      that big.
// Nothing is written without a gesture: looking at the screen
// (`PictureMemory.look`) is not given the layout, so it cannot write it.
//
// The seed is fixed: a failure names its seed and step, and runs again.

import { describe, expect, it } from 'vitest';
import { anyOverlap, arrange, type ArrangeBox, type Arranged, type ArrangeOptions } from './arrangement';
import { planGesture, type DrawnBox, type Gesture } from './gesture-saves';
import { PictureMemory, enginePicture, inPicture, pictureKey, resized, savePicture, type Sizes } from './reorganised';
import { LAYOUT_VERB, applyLayoutOps, diffLayoutOps, parseLayoutCode, updateLayoutEntry, type LayoutEntry } from '../layout';

const V = LAYOUT_VERB;
const OPTS: ArrangeOptions = {
	gap: 30,
	margin: { right: 40, bottom: 40 },
	first: { root: { x: 0, y: 0 }, inside: { x: 40, y: 80 } },
};
const TOP = 40;
const TOP_WITH_STRIP = 110;
/// How much taller a box is while it shows something (a preview, a value).
const GROWN_PX = 220;

type Kind = 'node' | 'group' | 'loop' | 'note';
interface N { id: string; kind: Kind; parentId?: string }
interface Point { x: number; y: number }
type Picture = Map<string, DrawnBox>;
interface State { nodes: N[]; layout: string; grown: Set<string>; memory: PictureMemory }

const local = (id: string): string => id.split('.').pop()!;
const scoped = (name: string, parent: string | undefined): string => (parent ? `${parent}.${name}` : name);
const isContainer = (n: N): boolean => n.kind === 'group' || n.kind === 'loop';

function rng(seed: number): () => number {
	let s = seed >>> 0;
	return () => {
		s = (s + 0x6d2b79f5) >>> 0;
		let t = s;
		t = Math.imul(t ^ (t >>> 15), t | 1);
		t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
		return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
	};
}

interface View {
	picture: Picture;
	boxes: ArrangeBox[];
	out: Map<string, Arranged>;
	tops: Map<string, number>;
	/// The size of each drawn box the screen sizes.
	now: Sizes;
	key: string;
	saved: Record<string, LayoutEntry>;
}

/// What the editor draws: each box at its place in the reorganised
/// picture known for this saved text, else at its saved place.
function view(state: State): View {
	const { nodes, layout, grown, memory } = state;
	const saved = parseLayoutCode(layout, V);
	const key = pictureKey(layout, V);
	const shown = memory.get(key)?.picture;
	const byId = new Map(nodes.map(n => [n.id, n]));
	const openOf = (n: N): boolean => isContainer(n) && (saved[n.id]?.expanded ?? true);
	const visible = (n: N): boolean => {
		if (n.parentId === undefined) return true;
		const p = byId.get(n.parentId)!;
		return openOf(p) && visible(p);
	};
	const boxes: ArrangeBox[] = [];
	const tops = new Map<string, number>();
	const now = new Map<string, string>();
	for (const n of nodes) {
		if (!visible(n)) continue;
		const e = saved[n.id];
		const at = shown?.places.get(n.id) ?? e;
		const open = openOf(n);
		const num = Number(local(n.id).slice(1));
		const more = grown.has(n.id) ? GROWN_PX : 0;
		let size: { w: number; h: number };
		if (n.kind === 'note') size = { w: e?.w ?? 150, h: e?.h ?? 60 };
		else if (isContainer(n)) {
			const given = open ? shown?.groupSizes.get(n.id) : undefined;
			size = open ? { w: Math.max(given?.width ?? 0, e?.w ?? 300), h: Math.max(given?.height ?? 0, e?.h ?? 200) } : { w: 200, h: 80 + more };
		} else size = { w: e?.w ?? 120 + 20 * (num % 5), h: (e?.h ?? 60 + 15 * (num % 4) + (e?.expanded ? 150 : 0)) + more };
		const top = n.kind === 'loop' && e?.configOpen ? TOP_WITH_STRIP : TOP;
		if (open) tops.set(n.id, top);
		if (n.kind !== 'note' && !open) now.set(n.id, `${size.w}x${size.h}`);
		boxes.push({
			id: n.id,
			...(n.parentId !== undefined ? { parent: n.parentId } : {}),
			...(at ? { x: at.x, y: at.y } : {}),
			...size,
			...(open ? { open: true, top } : {}),
			...(n.kind === 'note' ? { free: true } : {}),
		});
	}
	const out = arrange(boxes, OPTS);
	const picture: Picture = new Map();
	for (const b of boxes) {
		const a = out.get(b.id)!;
		picture.set(b.id, {
			x: a.x, y: a.y, w: a.w, h: a.h,
			...(b.parent !== undefined ? { parent: b.parent } : {}),
			...(isContainer(byId.get(b.id)!) ? { container: true } : {}),
			...(b.open ? { open: true } : {}),
		});
	}
	return { picture, boxes, out, tops, now, key, saved };
}

/// The stand-in for the layout engine: the boxes of each level in a row,
/// by id, each open container sized to hold its own row and never
/// smaller than the size the layout has for it (one a person chose).
function laidOut(boxes: ArrangeBox[], saved: Record<string, LayoutEntry>): { places: Map<string, Point>; groupSizes: Map<string, { width: number; height: number }> } {
	const places = new Map<string, Point>();
	const groupSizes = new Map<string, { width: number; height: number }>();
	const row = (level: string | undefined, top: number): { w: number; h: number } => {
		let x = 40;
		let tallest = 0;
		for (const b of boxes.filter(c => c.parent === level).sort((p, q) => (p.id < q.id ? -1 : 1))) {
			const fitted = b.open ? row(b.id, b.top ?? 0) : { w: b.w, h: b.h };
			const size = b.open ? { w: Math.max(fitted.w, saved[b.id]?.w ?? 0), h: Math.max(fitted.h, saved[b.id]?.h ?? 0) } : fitted;
			if (b.open) groupSizes.set(b.id, { width: size.w, height: size.h });
			places.set(b.id, { x, y: top + 10 });
			x += size.w + 30;
			tallest = Math.max(tallest, size.h);
		}
		return { w: Math.max(300, x + 10), h: Math.max(200, top + 10 + tallest + 40) };
	};
	row(undefined, 40);
	return { places, groupSizes };
}

/// Draw, look, reorganise when asked, until there is nothing left to do.
function settle(state: State): View {
	for (let round = 0; round < 4; round++) {
		const v = view(state);
		const todo = state.memory.look(v.key, v.now, [...v.picture.keys()], new Set(Object.keys(v.saved)), () => !anyOverlap(v.boxes, v.out));
		if (todo === 'nothing') return v;
		if (todo === 'reorganise') {
			const made = laidOut(v.boxes, v.saved);
			state.memory.setPicture(v.key, enginePicture(made.places, made.groupSizes, v.picture.keys(), v.now));
		}
	}
	throw new Error('the picture never settles');
}

/// Rule 5, read off a settled view.
function rule5(state: State, v: View): string[] {
	const known = state.memory.get(v.key);
	const allSaved = [...v.picture.keys()].every(id => v.saved[id]);
	if (known?.madeFor && allSaved && !resized(known.madeFor, v.now)) {
		return known.picture ? ['5: every box is at the size the saved places were made for and a reorganised picture is drawn'] : [];
	}
	if (!known?.picture) {
		return known?.madeFor && allSaved ? ['5: a box has another size than the saved places were made for and they are drawn'] : !allSaved ? ['5: a box has no saved place and the view is not reorganised'] : [];
	}
	const broken: string[] = [];
	if (resized(known.picture.sizes, v.now)) broken.push('5: the reorganised picture drawn was made for other sizes');
	for (const id of v.picture.keys()) if (!known.picture.places.has(id)) broken.push(`5: '${id}' is not in the reorganised picture drawn`);
	return broken;
}

/// A random program and a saved layout for it: some levels arranged by a
/// person, some not at all, some half.
function randomStart(rand: () => number): State {
	const int = (n: number): number => Math.floor(rand() * n);
	const nodes: N[] = [];
	const containers: Array<{ id: string; depth: number }> = [];
	const count = 3 + int(12);
	for (let i = 0; i < count; i++) {
		const inside = containers.length > 0 && rand() < 0.6 ? containers[int(containers.length)] : undefined;
		const depth = (inside?.depth ?? 0) + 1;
		const r = rand();
		const kind: Kind = r < 0.22 && depth <= 3 ? 'group' : r < 0.3 && depth <= 3 ? 'loop' : r < 0.38 ? 'note' : 'node';
		const id = scoped(`n${i}`, inside?.id);
		nodes.push({ id, kind, ...(inside ? { parentId: inside.id } : {}) });
		if (kind === 'group' || kind === 'loop') containers.push({ id, depth });
	}
	let layout = '';
	const state = (): State => ({ nodes, layout, grown: new Set(), memory: new PictureMemory() });
	if (rand() < 0.15) return state();
	const arranged = new Map<string, number>();
	for (const n of nodes) {
		const level = n.parentId ?? '';
		if (!arranged.has(level)) arranged.set(level, rand() < 0.2 ? 0 : rand() < 0.7 ? 1 : 0.7);
		if (rand() >= arranged.get(level)!) continue;
		const sized = isContainer(n) && rand() < 0.3;
		const fold = isContainer(n) ? (rand() < 0.25 ? false : rand() < 0.2 ? true : undefined) : n.kind === 'node' && rand() < 0.1 ? true : undefined;
		layout = updateLayoutEntry(
			layout, n.id, int(1500) - (n.parentId === undefined ? 100 : 0), int(1500) - (n.parentId === undefined ? 100 : 0),
			sized ? 250 + int(400) : undefined, sized ? 150 + int(400) : undefined,
			fold, n.kind === 'loop' && rand() < 0.3 ? true : undefined, V,
		);
	}
	return state();
}

interface Made { gesture: Gesture; nothing: boolean }

function randomGesture(rand: () => number, nodes: N[], picture: Picture): Made {
	const int = (n: number): number => Math.floor(rand() * n);
	const pick = <T,>(list: readonly T[]): T => list[int(list.length)];
	const drawn = [...picture.keys()];
	const hidden = nodes.filter(n => !picture.has(n.id)).map(n => n.id);
	const abs = (id: string): Point => {
		const b = picture.get(id)!;
		const p = b.parent !== undefined ? abs(b.parent) : { x: 0, y: 0 };
		return { x: p.x + b.x, y: p.y + b.y };
	};
	const r = rand();
	if (r < 0.35) {
		const boxes: Array<{ id: string; at: Point }> = [];
		const still = rand() < 0.12;
		if (rand() < 0.15) {
			// Everything selected, hidden boxes too, and dragged as one.
			const d = still ? { x: 0.3, y: -0.3 } : { x: int(600) - 300, y: int(600) - 300 };
			for (const n of nodes) {
				const b = picture.get(n.id);
				if (!b) boxes.push({ id: n.id, at: { x: int(400) + d.x, y: int(400) + d.y } });
				else if (b.parent === undefined) boxes.push({ id: n.id, at: { x: b.x + d.x, y: b.y + d.y } });
				else boxes.push({ id: n.id, at: { x: b.x, y: b.y } });
			}
		} else {
			// One or several boxes dragged as one: the same move for each,
			// and a box whose container is dragged too keeps its place in it.
			const ids = new Set<string>();
			const many = rand() < 0.3 ? 2 + int(2) : 1;
			for (let i = 0; i < many; i++) ids.add(pick(drawn));
			const openGroups = drawn.filter(id => picture.get(id)!.open);
			const lead = picture.get([...ids][0])!;
			let d: Point = { x: int(800) - 400 + 0.6, y: int(800) - 400 };
			if (still) d = { x: 0.3, y: -0.2 };
			else if (openGroups.length > 0 && rand() < 0.35) {
				// Dropped with the first one's centre in an open group.
				const g = pick(openGroups);
				const corner = abs(g);
				const from = abs([...ids][0]);
				const gb = picture.get(g)!;
				d = { x: corner.x + Math.floor(gb.w / 2 - lead.w / 2) - from.x, y: corner.y + Math.floor(gb.h / 2 - lead.h / 2) - from.y };
			}
			const under = (id: string): boolean => {
				for (let p = picture.get(id)!.parent; p !== undefined; p = picture.get(p)!.parent) if (ids.has(p)) return true;
				return false;
			};
			for (const id of ids) {
				const b = picture.get(id)!;
				boxes.push({ id, at: under(id) ? { x: b.x, y: b.y } : { x: b.x + d.x, y: b.y + d.y } });
			}
			if (hidden.length > 0 && rand() < 0.15) boxes.push({ id: pick(hidden), at: { x: int(400), y: int(400) } });
		}
		const wired = new Set(drawn.filter(id => picture.get(id)!.parent === undefined && rand() < 0.2));
		const nothing = boxes.every((b) => {
			const was = picture.get(b.id);
			return !was || (Math.abs(b.at.x - was.x) <= 0.5 && Math.abs(b.at.y - was.y) <= 0.5);
		});
		return { gesture: { kind: 'move', boxes, wired }, nothing };
	}
	if (r < 0.55) {
		const id = rand() < 0.1 ? (hidden.length > 0 && rand() < 0.5 ? pick(hidden) : 'ghost') : pick(drawn);
		const b = picture.get(id);
		if (!b) return { gesture: { kind: 'resize', id, at: { x: int(300), y: int(300) }, size: { w: 100 + int(300), h: 100 + int(300) } }, nothing: true };
		if (rand() < 0.15) return { gesture: { kind: 'resize', id, at: { x: b.x, y: b.y }, size: { w: b.w - 0.4, h: b.h + 0.4 } }, nothing: true };
		const fromCorner = rand() < 0.5;
		const dx = fromCorner ? (rand() < 0.3 ? 0 : int(400) - 150) : 0;
		const dy = fromCorner ? (rand() < 0.3 ? 0 : int(400) - 150) : 0;
		const size = fromCorner
			? { w: Math.max(40, b.w - dx), h: Math.max(40, b.h - dy) }
			: { w: 60 + int(600), h: 60 + int(600) };
		const moved = Math.abs(dx) > 0.5 || Math.abs(dy) > 0.5;
		const resized = Math.abs(size.w - b.w) > 1 || Math.abs(size.h - b.h) > 1;
		return { gesture: { kind: 'resize', id, at: { x: b.x + dx, y: b.y + dy }, size }, nothing: !moved && !resized };
	}
	if (r < 0.75) {
		const id = pick(nodes).id;
		const expanded = pick([true, false, null] as const);
		const b = picture.get(id);
		return { gesture: { kind: 'fold', id, expanded }, nothing: !b || (!!b.container && expanded !== null && !!b.open === expanded) };
	}
	const loops = nodes.filter(n => n.kind === 'loop');
	if (r < 0.8 && loops.length > 0) {
		const id = pick(loops).id;
		return { gesture: { kind: 'strip', id, configOpen: pick([true, false, null] as const) }, nothing: !picture.has(id) };
	}
	const all = nodes.filter(isContainer);
	const removed = new Set<string>();
	const dropped = new Set<string>();
	if (all.length > 0 && rand() < 0.85) {
		const g = pick(all).id;
		removed.add(g);
		for (const n of nodes) {
			if (!n.id.startsWith(`${g}.`)) continue;
			if (isContainer(n) ? rand() < 0.25 : rand() < 0.3) (isContainer(n) ? removed : dropped).add(n.id);
		}
	} else {
		const leaves = nodes.filter(n => !isContainer(n));
		if (leaves.length > 0) dropped.add(pick(leaves).id);
	}
	for (const g of removed) dropped.add(g);
	return {
		gesture: { kind: 'ungroup', removed, nodes: nodes.map(n => ({ id: n.id, ...(n.parentId !== undefined ? { parentId: n.parentId } : {}) })), dropped: [...dropped] },
		nothing: false,
	};
}

const norm = (e: LayoutEntry | undefined): string => (e === undefined ? 'none' : JSON.stringify([
	Math.round(e.x), Math.round(e.y), e.w === undefined ? null : Math.round(e.w), e.h === undefined ? null : Math.round(e.h),
	e.expanded ?? null, e.configOpen === true,
]));
const sameEntries = (a: string, b: string): boolean => {
	const x = parseLayoutCode(a, V);
	const y = parseLayoutCode(b, V);
	return Object.keys(x).length === Object.keys(y).length && Object.entries(x).every(([k, e]) => norm(e) === norm(y[k]));
};
const differs = (a: Picture, b: Picture): string | undefined => {
	if (a.size !== b.size) return 'another number of boxes is drawn';
	for (const [id, p] of a) {
		const q = b.get(id);
		if (!q) return `'${id}' is not drawn`;
		if (p.x !== q.x || p.y !== q.y || p.w !== q.w || p.h !== q.h) return `'${id}' was at ${p.x},${p.y} (${p.w}x${p.h}) and is at ${q.x},${q.y} (${q.w}x${q.h})`;
	}
	return undefined;
};

interface Stepped { next: State; broken: string[]; says: string }

/// Something that happens by itself: a box grows or shrinks back, or a
/// node arrives from the text with no saved place.
function happens(state: State, rand: () => number): Stepped {
	const int = (n: number): number => Math.floor(rand() * n);
	const before = settle(state);
	let next: State;
	let says: string;
	const leaves = [...before.now.keys()];
	if (rand() < 0.75 && leaves.length > 0) {
		const grown = new Set(state.grown);
		// Mostly one box, and mostly back again the next time.
		const id = state.grown.size > 0 && rand() < 0.6 ? [...state.grown][int(state.grown.size)] : leaves[int(leaves.length)];
		if (grown.has(id)) grown.delete(id);
		else grown.add(id);
		next = { ...state, grown };
		says = `'${id}' ${grown.has(id) ? 'grows' : 'shrinks back'}`;
	} else {
		const containers = state.nodes.filter(isContainer);
		const inside = containers.length > 0 && rand() < 0.5 ? containers[int(containers.length)] : undefined;
		let i = 100;
		while (state.nodes.some(n => local(n.id) === `n${i}`)) i++;
		const id = scoped(`n${i}`, inside?.id);
		next = { ...state, nodes: [...state.nodes, { id, kind: 'node', ...(inside ? { parentId: inside.id } : {}) }] };
		says = `'${id}' arrives from the text`;
	}
	const broken = rule5(next, settle(next));
	return { next, broken, says };
}

/// One gesture on `state`: the next state, and every rule it broke.
function gestures(state: State, rand: () => number): Stepped {
	const { nodes, layout: saved, memory } = state;
	const first = settle(state);
	const picture = first.picture;
	const { gesture, nothing } = randomGesture(rand, nodes, picture);
	const broken: string[] = [];

	// Saved the way the editor saves it.
	const plan = planGesture(picture, gesture, V);
	const mutate = memory.get(first.key)?.picture
		? inPicture(plan.layout, memory.get(first.key)!.picture!, picture, V, gesture.kind === 'ungroup' || plan.scopeMoves.length > 0)
		: plan.layout;
	let final = mutate(saved);
	memory.gestureSaved(first.key, pictureKey(final, V), first.now, new Set(picture.keys()));

	// The program after the gesture, and where each id went.
	const to = new Map<string, string | null>(nodes.map(n => [n.id, n.id]));
	let after: N[] = nodes;
	const rename = (from: string, into: string | undefined): void => {
		const next = scoped(local(from), into);
		const re = (id: string): string => (id === from || id.startsWith(`${from}.`) ? next + id.slice(from.length) : id);
		after = after.map(n => ({ ...n, id: re(n.id), ...(n.id === from ? { parentId: into } : n.parentId !== undefined ? { parentId: re(n.parentId) } : {}) }));
		for (const [old, now] of to) if (now !== null) to.set(old, re(now));
	};
	/// The boxes the gesture itself moves, by their id before.
	const moved = new Set<string>();
	if (gesture.kind === 'move') {
		for (const b of gesture.boxes) moved.add(b.id);
		for (const m of plan.scopeMoves) {
			moved.add(m.id);
			if (!picture.has(m.id) || (m.into !== undefined && !picture.get(m.into)?.open)) broken.push(`4: '${m.id}' changes group to somewhere that is not drawn open`);
		}
		for (const m of plan.scopeMoves) rename(to.get(m.id)!, m.into === undefined ? undefined : to.get(m.into)!);
	} else if (gesture.kind === 'strip') {
		// Its boxes sit below the strip, which is taller or shorter now.
		for (const [id, b] of picture) if (b.parent === gesture.id) moved.add(id);
	} else if (gesture.kind === 'ungroup') {
		const byId = new Map(nodes.map(n => [n.id, n]));
		const gone = new Set(gesture.dropped);
		const idAfter = (n: N): string => {
			let p = n.parentId;
			while (p !== undefined && gesture.removed.has(p)) p = byId.get(p)!.parentId;
			return scoped(local(n.id), p === undefined ? undefined : idAfter(byId.get(p)!));
		};
		for (const n of nodes) {
			if (gone.has(n.id)) {
				to.set(n.id, null);
				continue;
			}
			to.set(n.id, idAfter(n));
			// A box that climbs out of a removed container is placed anew.
			if (n.parentId !== undefined && gesture.removed.has(n.parentId)) moved.add(n.id);
		}
		after = nodes.filter(n => !gone.has(n.id)).map((n) => {
			let p = n.parentId;
			while (p !== undefined && gesture.removed.has(p)) p = byId.get(p)!.parentId;
			return { id: to.get(n.id)!, kind: n.kind, ...(p !== undefined ? { parentId: to.get(p)! } : {}) };
		});
	}
	const says = gesture.kind === 'ungroup'
		? `ungroup ${JSON.stringify([...gesture.removed])} dropped ${JSON.stringify(gesture.dropped)}`
		: JSON.stringify(gesture, (_k, v) => (v instanceof Set ? [...v] : v));
	const orphan = after.find(n => n.parentId !== undefined && !after.some(p => p.id === n.parentId));
	if (orphan) {
		return { next: state, broken: [`4: '${orphan.id}' ends up inside '${orphan.parentId}', which is no box after the gesture (${JSON.stringify(plan.scopeMoves)})`], says };
	}
	const grown = new Set([...state.grown].flatMap((id) => {
		const now = to.get(id);
		return now ? [now] : [];
	}));
	let next: State = { nodes: after, layout: final, grown, memory };

	// Rule 6: a fold or a resize that changed something saves the view
	// reorganised around it, in the same undo step.
	const sizeGesture = (gesture.kind === 'fold' || gesture.kind === 'resize') && final !== saved;
	if (sizeGesture) {
		const v = view(next);
		const made = laidOut(v.boxes, v.saved);
		const { places } = enginePicture(made.places, made.groupSizes, v.picture.keys(), v.now);
		const keyWas = v.key;
		final = inPictureIfShown(memory, keyWas, layout => savePicture(layout, places, V), v.picture)(final);
		memory.gestureSaved(keyWas, pictureKey(final, V), v.now, new Set(v.picture.keys()));
		memory.setMadeFor(pictureKey(final, V), v.now);
		next = { ...next, layout: final };
	}

	const second = settle(next);
	broken.push(...rule5(next, second));
	const A = parseLayoutCode(final, V);
	const afterIds = new Set(after.map(n => n.id));
	const from = new Map<string, string>();
	for (const [old, now] of to) if (now !== null) from.set(now, old);

	// Rule 7: a size in the layout is one a person chose, and only a
	// resize of that box changes it. An open container is drawn at least
	// that big.
	const before = parseLayoutCode(saved, V);
	for (const [old, e] of Object.entries(before)) {
		const now = to.get(old);
		if (!now || e.w === undefined || (gesture.kind === 'resize' && gesture.id === old)) continue;
		if (A[now]?.w !== e.w || A[now]?.h !== e.h) broken.push(`7: '${now}' was given ${e.w}x${e.h} by hand and is saved as ${A[now]?.w}x${A[now]?.h}`);
		const drawn = second.picture.get(now);
		if (drawn?.open && (drawn.w < e.w || drawn.h < e.h!)) broken.push(`7: '${now}' was given ${e.w}x${e.h} by hand and is drawn at ${drawn.w}x${drawn.h}`);
	}
	for (const [key, e] of Object.entries(A)) {
		const old = from.get(key);
		if (e.w !== undefined && old !== undefined && before[old]?.w === undefined && !(gesture.kind === 'resize' && gesture.id === old)) {
			broken.push(`7: '${key}' is saved with a size and nobody resized it`);
		}
	}

	// Rule 3.
	if (nothing && final !== saved) broken.push('3: nothing changed and the layout text did');

	// Rule 4.
	for (const key of Object.keys(A)) if (!afterIds.has(key)) broken.push(`4: '${key}' is saved and no box has that id after the gesture`);
	for (const [key, b] of second.picture) {
		if (b.parent === undefined) continue;
		const outer = second.picture.get(b.parent)!;
		const free = after.find(n => n.id === key)!.kind === 'note';
		if (b.x + b.w > outer.w || b.y + b.h > outer.h || (!free && (b.x < 0 || b.y < second.tops.get(b.parent)!))) broken.push(`4: '${key}' is drawn out of '${b.parent}'`);
	}

	if (sizeGesture) {
		// Rule 6.
		if (memory.get(second.key)?.picture) broken.push('6: a fold or a resize left a reorganised picture that is not saved');
		for (const id of second.picture.keys()) if (!A[id]) broken.push(`6: '${id}' is drawn and was not saved with the fold or the resize`);
	} else if (memory.get(second.key)?.picture) {
		// Rule 1. A gesture that saved places leaves them on screen.
		// Only a box it uncovered, with no saved place, makes the view
		// reorganise after it (rule 5).
		if (second.key !== first.key && [...second.picture.keys()].every(id => A[id])) {
			broken.push('1: the gesture saved places, every box has one, and the view was reorganised all the same');
		}
	} else {
		// Rule 1. An open container keeps its place; its size is the one
		// that holds what is inside it.
		for (const [key, b] of second.picture) {
			const old = from.get(key)!;
			const was = picture.get(old);
			if (!was || moved.has(old)) continue;
			if (was.x !== b.x || was.y !== b.y || (!b.open && !was.open && (was.w !== b.w || was.h !== b.h))) {
				broken.push(`1: '${key}' was at ${was.x},${was.y} (${was.w}x${was.h}) and is drawn at ${b.x},${b.y} (${b.w}x${b.h}), and the gesture did not move it`);
			}
		}
	}

	// Rule 2. The undo is by entry, so the lines of the file can come
	// back in another order: the same places.
	const undone = applyLayoutOps(final, diffLayoutOps(final, saved));
	if (!sameEntries(undone, saved)) broken.push('2: undo does not give back the layout from before');
	else {
		const back: State = { ...state, layout: undone };
		const how = differs(picture, settle(back).picture);
		if (how) broken.push(`2: after undo, ${how}`);
		// Sometimes the person does undo, and goes on from there.
		if (broken.length === 0 && rand() < 0.2) return { next: back, broken, says: `${says}, then undo` };
	}
	return { next, broken, says };
}

/// `mutate` as the editor records it over the saved text `key`.
function inPictureIfShown(memory: PictureMemory, key: string, mutate: (layout: string) => string, picture: Picture): (layout: string) => string {
	const shown = memory.get(key)?.picture;
	return shown ? inPicture(mutate, shown, picture, V) : mutate;
}

describe('every gesture, and everything that happens by itself, on random pictures', () => {
	it('keeps the rules', () => {
		const found: string[] = [];
		const byRule = new Map<string, number>();
		let steps = 0;
		for (let seed = 1; seed <= 400; seed++) {
			const rand = rng(seed);
			let state = randomStart(rand);
			// A file just opened: drawn, never written.
			const opened = rule5(state, settle(state));
			for (const b of opened) found.push(`seed ${seed}, on opening: ${b}`);
			for (let n = 0; n < 8 && state.nodes.length > 0 && opened.length === 0; n++) {
				const before = state.layout;
				const { next, broken, says } = rand() < 0.4 ? happens(state, rand) : gestures(state, rand);
				steps++;
				for (const b of broken) {
					byRule.set(b[0], (byRule.get(b[0]) ?? 0) + 1);
					if (found.length < 8) found.push(`seed ${seed}, step ${n + 1}: ${b}\n    ${says}\n    layout before: ${JSON.stringify(before)}`);
				}
				// A broken rule can leave a state no later step means
				// anything on.
				if (broken.length > 0) break;
				state = next;
			}
		}
		const counts = [...byRule].sort().map(([rule, n]) => `${rule}: ${n}`).join(', ');
		expect(found.length === 0 ? '' : `rules broken (${counts}) in ${steps} steps\n${found.join('\n')}`).toBe('');
	});
});
