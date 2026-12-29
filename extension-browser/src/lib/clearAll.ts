// What an install answers a clear-all (`DELETE /signal-token/signals`),
// read apart from the call so it can be tested: the browser extension
// has no test runner, and extension-vscode's runs this file's test.

/** What a clear-all could not clear, with the install's own words for
 *  why: a project whose triggers stayed up (by its name), or a run whose
 *  cancel failed (by its id). */
export type Stayed = { project: string; error: string } | { run: string; error: string };

/** What one clear-all did: the counts, and what it could not clear. */
export interface ClearAllAnswer {
  runsCancelled: number;
  entrySignalsDropped: number;
  stayed: Stayed[];
}

/** Read the body of a clear-all answer, `undefined` when it is not one.
 *  The install sends this same body with 200 when everything went, and
 *  with 409 or 500 when a project or a run could not be cleared: the
 *  rest was cleared all the same, so the counts hold either way. */
export function readClearAllAnswer(body: unknown): ClearAllAnswer | undefined {
  if (typeof body !== 'object' || body === null) return undefined;
  const { runIdsCancelled, entrySignalsDropped, failures } = body as Record<string, unknown>;
  if (typeof runIdsCancelled !== 'number' || typeof entrySignalsDropped !== 'number' || !Array.isArray(failures)) {
    return undefined;
  }
  const stayed: ClearAllAnswer['stayed'] = [];
  for (const failure of failures as unknown[]) {
    if (typeof failure !== 'object' || failure === null) return undefined;
    const { project, run, error } = failure as Record<string, unknown>;
    if (typeof error !== 'string') return undefined;
    if (typeof project === 'string') stayed.push({ project, error });
    else if (typeof run === 'string') stayed.push({ run, error });
    else return undefined;
  }
  return { runsCancelled: runIdsCancelled, entrySignalsDropped, stayed };
}

/** The sentences naming each project whose triggers stayed up and each
 *  run that could not be cancelled, `''` when there is neither. Each
 *  starts with a space, to follow the counts. */
export function sayStayed(stayed: ClearAllAnswer['stayed']): string {
  const projects: string[] = [];
  const runs: string[] = [];
  for (const one of stayed) {
    if ('project' in one) projects.push(`${one.project} (${one.error})`);
    else runs.push(`${one.run} (${one.error})`);
  }
  let said = '';
  if (projects.length > 0) {
    said += ` The triggers of ${projects.length === 1 ? 'one project' : `${projects.length} projects`} are still up: ${projects.join('; ')}.`;
  }
  if (runs.length > 0) {
    said += ` ${runs.length === 1 ? 'One run' : `${runs.length} runs`} could not be cancelled: ${runs.join('; ')}.`;
  }
  return said;
}
