// A browser consent, start to finish: begin it, open the provider's page,
// then ask for the outcome every couple of seconds until the callback has
// landed, the provider refused, or the person stops waiting (a sign-in is
// the person's own pace, so there is no deadline). A poll the server
// refuses throws, which ends the wait: a sign-in that expired or is
// unknown answers 410, and its message says to start again. One it could
// not answer for now (`polled`) does not.

import type { ConnectTransport, ConsentStart } from './transport';
import type { GrantSummary } from './wire';

/** What one poll of a sign-in or a chooser answered; `null`, like one that
 *  has not landed, when weft could not answer it for now (its own 503):
 *  asked again it answers the same. */
// SYNC: polled <-> crates/weft-core/src/install.rs (asks_again), src/core/transport.ts InstanceDoorError, packages/weft-graph/src/webview/host.ts AccessRefused
export async function polled<T>(poll: Promise<T>): Promise<T | null> {
	try {
		return await poll;
	} catch (e) {
		if (e instanceof Error && 'status' in e && e.status === 503 && 'fromInstall' in e && e.fromInstall === true) return null;
		throw e;
	}
}

export interface ConsentWait {
	/** Stop waiting (the person closed the page, or chose something
	 *  else); a stopped wait answers `null`. */
	stopped(): boolean;
	/** Called once the provider's page is open and the wait starts. */
	onWaiting?(): void;
	/** Milliseconds between polls; 2000 by default. */
	intervalMs?: number;
	sleep?(ms: number): Promise<void>;
}

/** The connection a consent ended with, or `null` when the wait was
 *  stopped. A refused consent throws, naming why. */
export async function runConsent(
	transport: ConnectTransport,
	request: ConsentStart,
	wait: ConsentWait,
): Promise<GrantSummary | null> {
	const started = await transport.beginConsent(request);
	transport.openExternal(started.consentUrl);
	wait.onWaiting?.();
	const sleep = wait.sleep ?? ((ms: number) => new Promise<void>((r) => setTimeout(r, ms)));
	for (;;) {
		await sleep(wait.intervalMs ?? 2000);
		if (wait.stopped()) return null;
		const outcome = await polled(transport.consentOutcome(started.state));
		if (wait.stopped()) return null;
		if (!outcome) continue;
		if (outcome.error) throw new Error(outcome.error);
		if (outcome.grant) return outcome.grant;
	}
}
