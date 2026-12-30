// How weft tells a caller that the run answering them failed: the same plain
// words everywhere, and the run's id. A page reads it in more than one shape
// (a body, the last line of a stream, a socket's close reason), and
// `failedRunIn` knows them all. On the site's server, `weftPassThrough`
// replaces the words in a body itself (`failureMessage`).

/** The words weft uses for every failed run.
 *  SYNC: PLAIN_FAILURE <-> crates/weft-core/src/caller.rs PLAIN_FAILURE */
export const PLAIN_FAILURE = 'Something went wrong';

const RUN_ID = '[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}';
const FAILURE_LINE = new RegExp(`^(?:\\[error\\] )?${PLAIN_FAILURE} \\(run (${RUN_ID})\\)$`);
const WHOLE_RUN_ID = new RegExp(`^${RUN_ID}$`);

/** The id of the run `said` says has failed, or `null` when `said` is
 *  anything but weft's own failure. `said` is one whole item: a JSON body or
 *  the last line of a JSON-lines answer, the data of an `error` event, the
 *  last line of any other stream, or a socket's close reason (what
 *  `openLiveSocket` gives `onDrop`). Every shape is matched whole, so a
 *  program's answer that only mentions those words is not one.
 *  SYNC: failedRunIn <-> crates/weft-core/src/caller.rs PlainFailure, ResponseHead::in_band_error, packages/weft-connect/src/server/passthrough.ts PlainFailure */
export function failedRunIn(said: string): string | null {
	const item = said.trim();
	const inLine = FAILURE_LINE.exec(item)?.[1];
	if (inLine !== undefined) return inLine;
	if (!item.startsWith('{')) return null;
	let read: Record<string, unknown>;
	try {
		read = JSON.parse(item) as Record<string, unknown>;
	} catch {
		return null;
	}
	const { error, runId, status, ...more } = read;
	if (error !== PLAIN_FAILURE || typeof runId !== 'string' || !WHOLE_RUN_ID.test(runId)) return null;
	if ((status !== undefined && typeof status !== 'number') || Object.keys(more).length > 0) return null;
	return runId;
}
