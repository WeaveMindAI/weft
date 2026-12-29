import { describe, expect, it } from 'vitest';
import { LAYOUT_VERB, SIMPLIFIED_LAYOUT_VERB, parseLayoutCode, updateLayoutEntry } from '../layout';
import {
	LookSchedule, PictureMemory, choosePicture, enginePicture, inPicture, pictureKey, resized, savePicture, screenState,
	type Known, type Reorganised, type Sizes,
} from './reorganised';

const sizes = (o: Record<string, string>): Sizes => new Map(Object.entries(o));
const picture = (ids: string[], made: Sizes): Reorganised => ({
	places: new Map(ids.map((id, i) => [id, { x: i * 300, y: 0 }])),
	groupSizes: new Map(),
	sizes: made,
});
const never = (): boolean => { throw new Error('fits was asked'); };

describe('resized', () => {
	it('is true when a box both have has another size', () => {
		expect(resized(sizes({ a: '200x100', b: '200x100' }), sizes({ a: '200x100', b: '200x300' }))).toBe(true);
		expect(resized(sizes({ a: '200x100' }), sizes({ a: '200x100' }))).toBe(false);
	});
	it('does not count a box only one of them has', () => {
		expect(resized(sizes({ a: '200x100', gone: '1x1' }), sizes({ a: '200x100', arrived: '9x9' }))).toBe(false);
	});
});

describe('choosePicture', () => {
	const small = sizes({ a: '200x100', b: '200x100' });
	const grown = sizes({ a: '200x400', b: '200x100' });
	const both = ['a', 'b'];
	const saved = new Set(both);

	it('draws the saved places when every box has the size they were made for', () => {
		expect(choosePicture({ madeFor: small }, small, both, saved, never)).toBe('saved');
	});

	it('a box that grew makes the view reorganise', () => {
		expect(choosePicture({ madeFor: small }, grown, both, saved, never)).toBe('reorganise');
	});

	it('keeps the reorganised picture while the sizes are the ones it was made for', () => {
		const known: Known = { madeFor: small, picture: picture(both, grown) };
		expect(choosePicture(known, grown, both, saved, never)).toBe('keep');
	});

	it('reorganises again when a size moves on from the picture on screen', () => {
		const known: Known = { madeFor: small, picture: picture(both, grown) };
		expect(choosePicture(known, sizes({ a: '200x700', b: '200x100' }), both, saved, never)).toBe('reorganise');
	});

	it('brings the saved places back when every box is back at the size they were made for', () => {
		const known: Known = { madeFor: small, picture: picture(both, grown) };
		expect(choosePicture(known, small, both, saved, never)).toBe('back-to-saved');
	});

	it('a file seen for the first time is taken as it is when its places fit the sizes on screen', () => {
		expect(choosePicture(undefined, grown, both, saved, () => true)).toBe('saved-first-seen');
	});

	it('a file seen for the first time is reorganised when its places do not fit', () => {
		expect(choosePicture(undefined, grown, both, saved, () => false)).toBe('reorganise');
	});

	it('a file reorganised at first sight keeps its picture, and never comes back to places nobody here made', () => {
		const known: Known = { picture: picture(both, grown) };
		expect(choosePicture(known, grown, both, saved, never)).toBe('keep');
		expect(choosePicture(known, small, both, saved, never)).toBe('reorganise');
	});

	it('a box with no saved place makes the view reorganise, whatever the sizes', () => {
		const three = ['a', 'b', 'new'];
		const now = sizes({ a: '200x100', b: '200x100', new: '200x100' });
		expect(choosePicture({ madeFor: small }, now, three, saved, never)).toBe('reorganise');
		expect(choosePicture(undefined, now, three, saved, never)).toBe('reorganise');
		// Once reorganised with it, the picture is kept.
		expect(choosePicture({ madeFor: small, picture: picture(three, now) }, now, three, saved, never)).toBe('keep');
	});

	it('a box the picture on screen does not have makes the view reorganise', () => {
		const known: Known = { madeFor: small, picture: picture(both, grown) };
		const now = sizes({ a: '200x400', b: '200x100', new: '200x100' });
		expect(choosePicture(known, now, ['a', 'b', 'new'], saved, never)).toBe('reorganise');
	});
});

describe('PictureMemory', () => {
	it('keeps what is known by saved text, so an undo that brings a text back brings its picture back', () => {
		const memory = new PictureMemory();
		const made = sizes({ a: '200x100' });
		const drawn = picture(['a'], sizes({ a: '200x400' }));
		memory.setMadeFor('before', made);
		memory.setPicture('before', drawn);
		// A gesture saved another text; the undo comes back to this one.
		memory.setMadeFor('after', drawn.sizes);
		expect(memory.get('before')).toEqual({ madeFor: made, picture: drawn });
		expect(memory.get('after')).toEqual({ madeFor: drawn.sizes });
	});

	it('dropping the picture keeps what the saved places were made for', () => {
		const memory = new PictureMemory();
		const made = sizes({ a: '200x100' });
		memory.setMadeFor('k', made);
		memory.setPicture('k', picture(['a'], made));
		memory.dropPicture('k');
		expect(memory.get('k')).toEqual({ madeFor: made });
	});

	it('forgets the oldest texts past its limit, and a text used again is not the oldest', () => {
		const memory = new PictureMemory(2);
		memory.setMadeFor('one', sizes({}));
		memory.setMadeFor('two', sizes({}));
		memory.setMadeFor('one', sizes({ a: '1x1' }));
		memory.setMadeFor('three', sizes({}));
		expect(memory.get('two')).toBeUndefined();
		expect(memory.get('one')).toBeDefined();
		expect(memory.get('three')).toBeDefined();
	});
});

describe('look', () => {
	it('forgets the size of a box that is gone, so another box given its id is not taken as resized', () => {
		const memory = new PictureMemory();
		memory.setMadeFor('k', sizes({ a: '200x100', b: '200x100' }));
		const saved = new Set(['a', 'b']);
		// `b` was deleted (from the text: the saved places did not change).
		expect(memory.look('k', sizes({ a: '200x100' }), ['a'], saved, never)).toBe('nothing');
		expect(memory.get('k')!.madeFor).toEqual(sizes({ a: '200x100' }));
		// Another box is called `b` now, at another size.
		expect(memory.look('k', sizes({ a: '200x100', b: '300x300' }), ['a', 'b'], saved, never)).toBe('nothing');
	});
});

describe('enginePicture', () => {
	it('gives a place to the drawn boxes the engine placed, and none to a box it was not asked about', () => {
		// `late` arrived while the engine worked.
		const made = enginePicture(
			new Map([['a', { x: 40, y: 40 }], ['hidden', { x: 1, y: 1 }]]), new Map(), ['a', 'late'], sizes({ a: '200x100' }),
		);
		expect([...made.places]).toEqual([['a', { x: 40, y: 40 }]]);
		// So the picture is seen not to cover it, and the view is laid out again.
		const now = sizes({ a: '200x100', late: '200x100' });
		expect(choosePicture({ picture: made }, now, ['a', 'late'], new Set(['a']), never)).toBe('reorganise');
		// And saving the picture writes nothing for it.
		expect(parseLayoutCode(savePicture('', made.places, LAYOUT_VERB), LAYOUT_VERB)).toEqual({ a: { x: 40, y: 40 } });
	});
});

describe('savePicture', () => {
	const places = new Map([['a', { x: 40, y: 40 }], ['g', { x: 300, y: 40 }], ['g.b', { x: 40, y: 80 }]]);

	it('saves every box of the picture at its place', () => {
		expect(parseLayoutCode(savePicture('', places, LAYOUT_VERB), LAYOUT_VERB)).toEqual({
			a: { x: 40, y: 40 }, g: { x: 300, y: 40 }, 'g.b': { x: 40, y: 80 },
		});
	});

	it('writes no size: the one a person chose for a group is kept, and a group nobody resized gets none', () => {
		const layout = updateLayoutEntry('', 'g', 0, 0, 900, 700, undefined, undefined, LAYOUT_VERB);
		expect(parseLayoutCode(savePicture(layout, places, LAYOUT_VERB), LAYOUT_VERB).g).toEqual({ x: 300, y: 40, w: 900, h: 700 });
		expect(parseLayoutCode(savePicture('', places, LAYOUT_VERB), LAYOUT_VERB).g).toEqual({ x: 300, y: 40 });
	});

	it('keeps the fold and the strip the layout has for a box, a box that is not drawn, and the other view', () => {
		let layout = updateLayoutEntry('', 'a', 0, 0, 320, 240, true, undefined, LAYOUT_VERB);
		layout = updateLayoutEntry(layout, 'hidden', 5, 5, undefined, undefined, undefined, undefined, LAYOUT_VERB);
		layout = updateLayoutEntry(layout, 'a', 7, 7, undefined, undefined, undefined, undefined, SIMPLIFIED_LAYOUT_VERB);
		const saved = savePicture(layout, places, LAYOUT_VERB);
		const next = parseLayoutCode(saved, LAYOUT_VERB);
		expect(next.a).toEqual({ x: 40, y: 40, w: 320, h: 240, expanded: true });
		expect(next.hidden).toEqual({ x: 5, y: 5 });
		expect(parseLayoutCode(saved, SIMPLIFIED_LAYOUT_VERB).a).toEqual({ x: 7, y: 7 });
	});
});

describe('inPicture', () => {
	const onScreen = new Map([['a', { x: 40, y: 40 }], ['b', { x: 300, y: 40 }]]);
	const shown = picture(['a', 'b'], sizes({}));
	const saved = 'a @layout 0 0\nb @layout 0 150\n';
	const move = (layout: string): string => updateLayoutEntry(layout, 'b', 500, 40, undefined, undefined, undefined, undefined, LAYOUT_VERB);

	it('saves the picture, then the change', () => {
		const next = parseLayoutCode(inPicture(move, shown, onScreen, LAYOUT_VERB)(saved), LAYOUT_VERB);
		expect(next).toEqual({ a: { x: 40, y: 40 }, b: { x: 500, y: 40 } });
	});

	it('saves nothing when the gesture changed nothing of the places', () => {
		expect(inPicture(layout => layout, shown, onScreen, LAYOUT_VERB)(saved)).toBe(saved);
		const other = (layout: string): string => updateLayoutEntry(layout, 'a', 1, 1, undefined, undefined, undefined, undefined, SIMPLIFIED_LAYOUT_VERB);
		expect(parseLayoutCode(inPicture(other, shown, onScreen, LAYOUT_VERB)(saved), LAYOUT_VERB)).toEqual(parseLayoutCode(saved, LAYOUT_VERB));
	});

	it('saves the picture for a gesture that changes the boxes, even when it writes no place', () => {
		// A box with no saved place was deleted: the others stay where
		// the person sees them.
		const next = parseLayoutCode(inPicture(layout => layout, shown, onScreen, LAYOUT_VERB, true)(saved), LAYOUT_VERB);
		expect(next).toEqual({ a: { x: 40, y: 40 }, b: { x: 300, y: 40 } });
	});
});

describe('inPicture: a box nobody placed', () => {
	it('is left out: drawn at a stopgap place while the view is laid out with it, it gets no saved place', () => {
		// `late` arrived from the text while a picture of `a` and `b` was
		// on screen. The person drags `b` before the view is laid out again.
		const shown = picture(['a', 'b'], sizes({}));
		const onScreen = new Map([['a', { x: 40, y: 40 }], ['b', { x: 300, y: 40 }], ['late', { x: 40, y: 500 }]]);
		const move = (layout: string): string => updateLayoutEntry(layout, 'b', 500, 40, undefined, undefined, undefined, undefined, LAYOUT_VERB);
		const next = parseLayoutCode(inPicture(move, shown, onScreen, LAYOUT_VERB)('a @layout 0 0\nb @layout 0 150\n'), LAYOUT_VERB);
		expect(next).toEqual({ a: { x: 40, y: 40 }, b: { x: 500, y: 40 } });
	});
	it('a box the picture lacks but the layout has a place for is saved where it is drawn', () => {
		const shown = picture(['a'], sizes({}));
		const onScreen = new Map([['a', { x: 40, y: 40 }], ['b', { x: 0, y: 150 }]]);
		const move = (layout: string): string => updateLayoutEntry(layout, 'a', 60, 40, undefined, undefined, undefined, undefined, LAYOUT_VERB);
		const next = parseLayoutCode(inPicture(move, shown, onScreen, LAYOUT_VERB)('a @layout 0 0\nb @layout 0 150\n'), LAYOUT_VERB);
		expect(next).toEqual({ a: { x: 60, y: 40 }, b: { x: 0, y: 150 } });
	});
});

describe('screenState', () => {
	it('changes with the saved places, a size, and a drawn box that has no size of its own', () => {
		const base = screenState('k', ['a'], sizes({ a: '200x100' }));
		expect(screenState('k', ['a'], sizes({ a: '200x100' }))).toBe(base);
		expect(screenState('k2', ['a'], sizes({ a: '200x100' }))).not.toBe(base);
		expect(screenState('k', ['a'], sizes({ a: '200x300' }))).not.toBe(base);
		// An annotation, or an empty open group, arrived from the text.
		expect(screenState('k', ['a', 'note'], sizes({ a: '200x100' }))).not.toBe(base);
	});
});

describe('LookSchedule', () => {
	it('starts the wait for a new screen, and not for the same one drawn again', () => {
		const looks = new LookSchedule();
		expect(looks.shows('s1')).toBe(true);
		// A run redraws the same boxes at every event.
		expect(looks.shows('s1')).toBe(false);
		expect(looks.shows('s1')).toBe(false);
		expect(looks.shows('s2')).toBe(true);
	});

	it('a look that came due while a box was not measured stays due until the screen can be read', () => {
		const looks = new LookSchedule();
		expect(looks.shows('s1')).toBe(true);
		// A keystroke rebuilt the boxes: for a frame none is measured.
		expect(looks.shows(null)).toBe(false);
		// The wait ends on that frame: no look.
		expect(looks.due(null, false)).toBe(false);
		// Measured again, the same screen as before: the wait starts again.
		expect(looks.shows('s1')).toBe(true);
		expect(looks.due('s1', false)).toBe(true);
		looks.lookedAt('s1');
		expect(looks.shows('s1')).toBe(false);
	});

	it('a look that came due while the pointer was held stays due too', () => {
		const looks = new LookSchedule();
		looks.shows('s1');
		expect(looks.due('s1', true)).toBe(false);
		expect(looks.shows('s1')).toBe(true);
	});

	it('starts nothing for a screen already looked at', () => {
		const looks = new LookSchedule();
		looks.shows('s1');
		looks.due('s1', false);
		looks.lookedAt('s1');
		looks.shows('s2');
		// Back before the wait ended (a box grew and shrank at once).
		expect(looks.shows('s1')).toBe(false);
	});

	it('does not ask the layout engine again about a screen it left a box out of, and asks about the next one', () => {
		const looks = new LookSchedule();
		expect(looks.mayAsk('s1')).toBe(true);
		looks.leftOut('s1');
		expect(looks.mayAsk('s1')).toBe(false);
		// A box arrived, or a size changed.
		expect(looks.mayAsk('s2')).toBe(true);
	});
});

describe('gestureSaved', () => {
	const drawn = picture(['a'], sizes({ a: '200x400' }));
	it('takes the places a gesture saved as made for the sizes of the picture it was made in', () => {
		const memory = new PictureMemory();
		memory.setMadeFor('before', sizes({ a: '200x100' }));
		memory.setPicture('before', drawn);
		memory.gestureSaved('before', 'after', sizes({ a: '1x1' }), new Set(['a']));
		expect(memory.get('after')).toEqual({ madeFor: drawn.sizes });
	});
	it('else as made for what the saved places before were made for, else for the sizes on screen', () => {
		const memory = new PictureMemory();
		memory.setMadeFor('before', sizes({ a: '200x100' }));
		memory.gestureSaved('before', 'after', sizes({ a: '1x1' }), new Set(['a']));
		expect(memory.get('after')).toEqual({ madeFor: sizes({ a: '200x100' }) });
		memory.gestureSaved('unknown', 'next', sizes({ a: '1x1' }), new Set(['a']));
		expect(memory.get('next')).toEqual({ madeFor: sizes({ a: '1x1' }) });
	});
	it('forgets the boxes that are no longer drawn', () => {
		const memory = new PictureMemory();
		memory.setMadeFor('before', sizes({ a: '200x100', gone: '50x50' }));
		memory.gestureSaved('before', 'after', null, new Set(['a']));
		expect(memory.get('after')).toEqual({ madeFor: sizes({ a: '200x100' }) });
	});
	it('leaves a text already known as it is: a redo comes back to it', () => {
		const memory = new PictureMemory();
		memory.setMadeFor('before', sizes({ a: '200x100' }));
		memory.setPicture('after', drawn);
		memory.gestureSaved('before', 'after', null, new Set(['a']));
		expect(memory.get('after')).toEqual({ picture: drawn });
	});
});

describe('pictureKey', () => {
	it('is the same for the same places of a view, whatever the other view or the view mode holds', () => {
		const one = updateLayoutEntry('', 'a', 1, 2, undefined, undefined, undefined, undefined, LAYOUT_VERB);
		const other = updateLayoutEntry(one, 'a', 9, 9, undefined, undefined, undefined, undefined, SIMPLIFIED_LAYOUT_VERB);
		expect(pictureKey(other, LAYOUT_VERB)).toBe(pictureKey(one, LAYOUT_VERB));
		expect(pictureKey(other, SIMPLIFIED_LAYOUT_VERB)).not.toBe(pictureKey(one, SIMPLIFIED_LAYOUT_VERB));
	});

	it('is another key while closed groups are drawn open over the same saved text', () => {
		const layout = 'g @layout 1 2 collapsed\n';
		const closed = pictureKey(layout, LAYOUT_VERB);
		expect(pictureKey(layout, LAYOUT_VERB, [])).toBe(closed);
		expect(pictureKey(layout, LAYOUT_VERB, ['g'])).not.toBe(closed);
		expect(pictureKey(layout, LAYOUT_VERB, ['h', 'g'])).toBe(pictureKey(layout, LAYOUT_VERB, ['g', 'h']));
	});

	it('does not depend on the order of the lines', () => {
		expect(pictureKey('a @layout 1 2\nb @layout 3 4\n', LAYOUT_VERB)).toBe(pictureKey('b @layout 3 4\na @layout 1 2\n', LAYOUT_VERB));
	});

	it('changes with a place, a size or a fold', () => {
		const base = updateLayoutEntry('', 'a', 1, 2, undefined, undefined, undefined, undefined, LAYOUT_VERB);
		const key = pictureKey(base, LAYOUT_VERB);
		expect(pictureKey(updateLayoutEntry(base, 'a', 1, 3, undefined, undefined, undefined, undefined, LAYOUT_VERB), LAYOUT_VERB)).not.toBe(key);
		expect(pictureKey(updateLayoutEntry(base, 'a', 1, 2, 10, 10, undefined, undefined, LAYOUT_VERB), LAYOUT_VERB)).not.toBe(key);
		expect(pictureKey(updateLayoutEntry(base, 'a', 1, 2, undefined, undefined, false, undefined, LAYOUT_VERB), LAYOUT_VERB)).not.toBe(key);
	});
});
