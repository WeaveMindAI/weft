import { describe, expect, it } from 'vitest';
import { containerChildrenTopPx, containerMinHeightPx, configStripPx, type ContainerChrome } from './container-chrome';
import { CONFIG_STRIP_BAR_PX, GROUP_PORTS_TOP_PX, GROUP_PORT_ROW_PX, expandedContainerMinPx } from '../constants/container-layout';

const port = (name: string) => ({ name, portType: 'String', required: false }) as never;
const group = (inputs: number, outputs: number, nodeType = 'Group'): ContainerChrome => ({
	id: 'g',
	nodeType,
	inputs: Array.from({ length: inputs }, (_, i) => port(`in${i}`)),
	outputs: Array.from({ length: outputs }, (_, i) => port(`out${i}`)),
});
const measure = (text: string): number => text.length * 6;
const fonts = { label: '', checkbox: '', expression: '', option: '' };

describe('the floor an open container draws at', () => {
	it('finding 5: grows with its ports, from the size of the ports alone', () => {
		// Ten ports a side need more than the container's own minimum. The
		// floor is worked out from the node, so no redraw can lose it.
		const floor = expandedContainerMinPx(false).h;
		expect(containerMinHeightPx(group(1, 1), false, 0)).toBe(floor);
		expect(containerMinHeightPx(group(10, 2), false, 0)).toBe(44 + 10 * GROUP_PORT_ROW_PX + 24);
		expect(containerMinHeightPx(group(10, 2), false, 0)).toBeGreaterThan(floor);
	});

	it('counts a port row as it is drawn: 30 px and the 6 px gap under it', () => {
		// Ten rows at 30 came out 60 px short of the column drawn, so the
		// last ports hung under the box.
		expect(GROUP_PORT_ROW_PX).toBe(36);
		expect(containerMinHeightPx(group(10, 2), false, 0)).toBe(428);
	});

	it('a loop has one more row a side (its index and done), and its strip adds its height', () => {
		expect(containerMinHeightPx(group(10, 2, 'Loop'), false, CONFIG_STRIP_BAR_PX)).toBe(44 + CONFIG_STRIP_BAR_PX + 11 * GROUP_PORT_ROW_PX + 24);
	});

	it('the simplified view draws no ports and no strip: the view\'s own minimum', () => {
		expect(containerMinHeightPx(group(10, 10, 'Loop'), true, 0)).toBe(expandedContainerMinPx(true).h);
		expect(configStripPx(group(1, 1, 'Loop'), true, true, 300, measure, fonts)).toBe(0);
	});

	it('a group with nothing to show has no strip; a loop always has one', () => {
		expect(configStripPx(group(1, 1), false, false, 300, measure, fonts)).toBe(0);
		expect(configStripPx(group(1, 1, 'Loop'), false, false, 300, measure, fonts)).toBe(CONFIG_STRIP_BAR_PX);
		expect(configStripPx(group(1, 1, 'Loop'), false, true, 300, measure, fonts)).toBeGreaterThan(CONFIG_STRIP_BAR_PX);
	});

	it('children stay below the strip when there is one, and anywhere when there is none', () => {
		expect(containerChildrenTopPx(0)).toBe(0);
		expect(containerChildrenTopPx(28)).toBe(GROUP_PORTS_TOP_PX + 28);
	});
});
