// How much of an open container its own chrome takes: the header, the
// config strip, the rows of its side ports. The container draws from this
// (`GroupNode`), and the arrangement uses it as the container's floor and
// as the line its children stay below, so neither has to tell the other.

import type { MetadataPort } from '../../../protocol';
import type { MetadataInput, PortDefinition } from '../types';
import { containerHasConfigStrip, declaredHomeValue, isLoopNodeType } from '../types';
import { CONFIG_STRIP_BAR_PX, GROUP_PORTS_TOP_PX, GROUP_PORT_ROW_PX, expandedContainerMinPx } from '../constants/container-layout';
import { configStripOpenPx, containerStripFields, type MeasureText, type StripField, type StripFonts } from './config-strip';

export interface ContainerChrome {
	id: string;
	nodeType: string;
	inputs: readonly PortDefinition[];
	outputs: readonly PortDefinition[];
	portLiterals?: Record<string, unknown>;
	config?: Record<string, unknown>;
	metadataPorts?: readonly MetadataPort[];
	metadataInputs?: Record<string, MetadataInput>;
}

const HEADER_PX = 44;
// Under the last row: the "+ input" button and the column's padding.
const PORT_ROWS_PAD_PX = 24;

/** The height of the config strip below the header: 0 when the container
 *  draws none (the simplified view never does), the thin bar when it is
 *  closed, else the open strip worked out from its content at `widthPx`,
 *  the width the box draws at. */
export function configStripPx(
	c: ContainerChrome,
	simplified: boolean,
	configOpen: boolean,
	widthPx: number,
	measure: MeasureText,
	fonts: StripFonts,
): number {
	if (simplified) return 0;
	if (!containerHasConfigStrip(c.nodeType, c.portLiterals, c.metadataPorts, c.metadataInputs)) return 0;
	if (!configOpen) return CONFIG_STRIP_BAR_PX;
	const literals = c.portLiterals ?? {};
	return configStripOpenPx({
		scope: c.id,
		fields: containerStripFields(c.id, isLoopNodeType(c.nodeType), literals, c.inputs),
		valueOf: (field: StripField) => declaredHomeValue(literals, c.config, field),
		metadataPorts: c.metadataPorts,
		metadataInputs: c.metadataInputs,
	}, widthPx, measure, fonts);
}

/** The smallest height an open container draws at: its header, its strip
 *  and one row per side port (a loop has one more on each side, its index
 *  and done), never under the container's own minimum for the view. */
export function containerMinHeightPx(c: ContainerChrome, simplified: boolean, stripPx: number): number {
	const floor = expandedContainerMinPx(simplified).h;
	// The simplified view draws one dot per side and no strip.
	if (simplified) return floor;
	const extra = isLoopNodeType(c.nodeType) ? 1 : 0;
	const rows = Math.max(c.inputs.length + extra, c.outputs.length + extra);
	return Math.max(floor, HEADER_PX + stripPx + rows * GROUP_PORT_ROW_PX + PORT_ROWS_PAD_PX);
}

/** The line an open container's children stay below: under its strip
 *  when it draws one. A container with no strip sets no line, so a box a
 *  person put near its header stays there. */
export function containerChildrenTopPx(stripPx: number): number {
	return stripPx > 0 ? GROUP_PORTS_TOP_PX + stripPx : 0;
}
