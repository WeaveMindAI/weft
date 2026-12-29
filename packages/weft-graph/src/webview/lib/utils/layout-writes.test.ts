import { describe, expect, it } from 'vitest';
import { writeBoxChange, writePlace } from './layout-writes';
import { SIMPLIFIED_LAYOUT_VERB } from '../layout';

const SAVED = 'g @layout 100 100 400x300 expanded\nn @layout 0 0\n';

describe('a gesture writes only what it changed', () => {
	it('finding 9: moving an open group saves its place, and keeps the size and the fold it had', () => {
		expect(writePlace(SAVED, 'g', { x: 500, y: 600 }, '@layout')).toBe('g @layout 500 600 400x300 expanded\nn @layout 0 0\n');
	});

	it('moving a box that has no saved size saves none', () => {
		// On screen the group may be drawn bigger (grown to hold its
		// children): that size is the editor's and stays out of the file.
		expect(writePlace('n @layout 0 0\n', 'g', { x: 5, y: 6 }, '@layout')).toBe('n @layout 0 0\ng @layout 5 6\n');
	});

	it('a fold keeps the saved place, wherever the box is drawn', () => {
		// The box is drawn at (100, 400), pushed clear of a neighbour.
		expect(writeBoxChange(SAVED, 'g', { x: 100, y: 400 }, { expanded: false }, '@layout'))
			.toBe('g @layout 100 100 400x300 collapsed\nn @layout 0 0\n');
	});

	it('a fold on a box with no saved place is written where it is drawn, with no size', () => {
		expect(writeBoxChange('', 'c', { x: 0, y: 500 }, { expanded: true }, '@layout')).toBe('c @layout 0 500 expanded\n');
	});

	it('a resize saves the size and keeps the place, unless the resize moved the box', () => {
		expect(writeBoxChange(SAVED, 'g', { x: 100, y: 400 }, { size: { w: 500, h: 350 } }, '@layout'))
			.toBe('g @layout 100 100 500x350 expanded\nn @layout 0 0\n');
		expect(writeBoxChange(SAVED, 'g', { x: 60, y: 400 }, { size: { w: 540, h: 350 }, movedTo: { x: 60, y: 400 } }, '@layout'))
			.toBe('g @layout 60 400 540x350 expanded\nn @layout 0 0\n');
	});

	it('a config strip opened keeps place, size and fold', () => {
		expect(writeBoxChange(SAVED, 'g', { x: 9, y: 9 }, { configOpen: true }, '@layout'))
			.toBe('g @layout 100 100 400x300 expanded configOpen\nn @layout 0 0\n');
	});

	it('writes into the view it is given', () => {
		expect(writePlace(SAVED, 'n', { x: 7, y: 8 }, SIMPLIFIED_LAYOUT_VERB)).toBe(SAVED + 'n @slayout 7 8\n');
	});
});
