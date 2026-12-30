import { describe, expect, it } from 'vitest';
import { pickFor } from './install-picks';
import type { InstallPicks } from '../../../protocol';
import type { PortDefinition } from '../types';

const access = (optional: boolean, service = 'slack'): PortDefinition => ({
	name: 'account',
	portType: 'Access',
	required: false,
	accepts: ['literal'],
	widget: { kind: 'access', service, optional },
});

describe('pickFor', () => {
	const picks: InstallPicks = {
		nodes: { bot: { account: { id: 'own' } } },
		services: { slack: { id: 'everyones' } },
	};

	it("takes the node's own pick first, then the project's for its service", () => {
		expect(pickFor(picks, 'bot', access(false))?.id).toBe('own');
		expect(pickFor(picks, 'ops', access(false))?.id).toBe('everyones');
		expect(pickFor(picks, 'ops', access(false, 'github'))).toBeUndefined();
	});

	it('never hands the projects connection to a node that runs without one', () => {
		expect(pickFor(picks, 'ops', access(true))).toBeUndefined();
		expect(pickFor(picks, 'bot', access(true))?.id).toBe('own');
	});
});
