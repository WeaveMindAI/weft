import { ERROR_PORT, type OutputWeightWire } from '../../../protocol';
import type { NodeFiring } from '../types';

const kb = (bytes: number): string => `${Math.ceil(bytes / 1024)} KB`;

/** What the graph and the inspector say of an output that came close to
 *  what a wire carries, or was cut to fit it. */
export function outputWeightNote(port: string, weight: OutputWeightWire): string {
	if (weight.leftOut) return `left out: ${kb(weight.bytes)}, more than a wire carries, with no safe place to cut. Nothing in this run read it`;
	if (!weight.cut) return `${kb(weight.bytes)}, close to the 100 KB a wire carries`;
	const { keptBytes, keptEnd, items, declare } = weight.cut;
	const which = keptEnd ? 'last' : 'first';
	const kept = items ? `${which} ${items.kept} of ${items.of} items` : `${which} ${kb(keptBytes)}`;
	const cut = `cut: ${kb(weight.bytes)}, of which the ${kept} went on`;
	if (port === ERROR_PORT) return `${cut}. All of it is in the run's log`;
	return declare
		? `${cut}. Declare it \`${declare}\` (\`-> (${port}: ${declare})\`) to get all of it as a stored file`
		: `${cut}. Have the node send less at a time, or store the data itself and send the stored file`;
}

/** The mark the graph puts on an output for its weight. */
export function outputWeightMark(weight: OutputWeightWire): string {
	if (weight.cut) return 'cut';
	return weight.leftOut ? 'left out' : 'near limit';
}

/** How much an output's weight matters to whoever looks: a cut one lost
 *  something somebody reads, one left out lost what nobody read, and one
 *  that came close lost nothing. */
const rank = (weight: OutputWeightWire): number => (weight.cut ? 2 : weight.leftOut ? 1 : 0);

/** What to mark on output `port` of a node over all its firings: the
 *  heaviest cut, else the heaviest left out, else the heaviest that only
 *  came close; undefined when none was any of these. */
export function heaviestWeight(firings: readonly Pick<NodeFiring, 'outputWeights'>[], port: string): OutputWeightWire | undefined {
	let heaviest: OutputWeightWire | undefined;
	for (const firing of firings) {
		const weight = firing.outputWeights?.[port];
		if (!weight) continue;
		const wins = !heaviest
			|| rank(weight) > rank(heaviest)
			|| (rank(weight) === rank(heaviest) && weight.bytes > heaviest.bytes);
		if (wins) heaviest = weight;
	}
	return heaviest;
}
