// SYNC: SHORT_LEN <-> crates/weft-core/src/run_id.rs SHORT_LEN
/** The characters of a run's short form: its id's first three groups and
 *  the dashes between them. Every command that takes a run takes this
 *  form back. */
const SHORT_LEN = 18;

/** A run's short form, for a label or a line. */
export function shortRunId(runId: string): string {
  return runId.slice(0, SHORT_LEN);
}
