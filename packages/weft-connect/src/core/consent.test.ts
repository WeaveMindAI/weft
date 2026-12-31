import { describe, expect, it } from 'vitest';
import { runConsent } from './consent';
import { InstanceDoorError, type ConnectTransport } from './transport';
import type { ConsentOutcome, GrantSummary } from './wire';

const grant: GrantSummary = { id: 'g', service: 's', scopes: [], permissionsVerified: true, owner: 'author', door: 'own', hasCredential: true };

function transport(outcomes: ConsentOutcome[]): ConnectTransport & { opened: string[] } {
	const opened: string[] = [];
	return {
		opened,
		allowsSharedKey: false,
		connections: async () => [],
		forget: async () => {},
		doors: async () => ({ sharedApps: [], sharedCredential: false, redirectUri: null, offeredWays: [] }),
		connectDirect: async () => ({ grant }),
		beginConsent: async () => ({ consentUrl: 'https://provider/consent', state: 'st' }),
		consentOutcome: async () => outcomes.shift() ?? null,
		openExternal: (url) => opened.push(url),
	};
}

const request = { spec: { service: 's', acquisition: { kind: 'oauth2' as const } }, door: 'own' as const, permissions: [], sharedApp: null, upgradeGrantId: null, registration: null };
const now = { sleep: async () => {} };

describe('a browser consent', () => {
	it('opens the provider and waits for the connection', async () => {
		const t = transport([null, null, { grant }]);
		expect(await runConsent(t, request, { stopped: () => false, ...now })).toEqual(grant);
		expect(t.opened).toEqual(['https://provider/consent']);
	});

	it('says why the provider refused', async () => {
		await expect(runConsent(transport([{ error: 'denied' }]), request, { stopped: () => false, ...now })).rejects.toThrow('denied');
	});

	it('waits as long as the person does, and answers nothing once stopped', async () => {
		expect(await runConsent(transport([]), request, { stopped: () => true, ...now })).toBeNull();
		let polls = 0;
		const late = transport([]);
		late.consentOutcome = async () => (++polls < 500 ? null : { grant });
		expect(await runConsent(late, request, { stopped: () => false, ...now })).toEqual(grant);
	});

	it('goes on waiting past a poll the server could not answer for now', async () => {
		const busy = transport([]);
		let polls = 0;
		busy.consentOutcome = async () => {
			if (++polls === 1) throw new InstanceDoorError('try again shortly', 503, true);
			return { grant };
		};
		expect(await runConsent(busy, request, { stopped: () => false, ...now })).toEqual(grant);
		for (const [said, status, fromInstall] of [['already finished', 410, true], ['the site is down', 503, false]] as const) {
			polls = 0;
			busy.consentOutcome = async () => {
				if (++polls === 1) throw new InstanceDoorError(said, status, fromInstall);
				return { grant };
			};
			await expect(runConsent(busy, request, { stopped: () => false, ...now })).rejects.toThrow(said);
		}
	});

	it('ends the wait when the server refuses the poll', async () => {
		const gone = transport([]);
		gone.consentOutcome = async () => {
			throw new Error('unknown state');
		};
		await expect(runConsent(gone, request, { stopped: () => false, ...now })).rejects.toThrow('unknown state');
	});
});
