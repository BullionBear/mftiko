import assert from 'node:assert/strict';
import { test } from 'node:test';
import type { SessionRecord } from './src/lib/api.ts';
import { usedRepositories } from './src/lib/repositories.ts';

function record(created_at: string, repository: string): Pick<SessionRecord, 'created_at' | 'spec'> {
	return { created_at, spec: { strategy: { repository } } as SessionRecord['spec'] };
}

test('each repository once, with its newest session, the last used first', () => {
	assert.deepEqual(
		usedRepositories([
			record('2026-12-31T03:00:00Z', 'ghcr.io/acme/chase'),
			record('2026-12-31T02:00:00Z', 'registry:5000/strategies/hello'),
			record('2026-12-31T01:00:00Z', 'ghcr.io/acme/chase'),
			record('2026-12-30T00:00:00Z', 'registry:5000/strategies/hello')
		]),
		[
			{ repository: 'ghcr.io/acme/chase', lastUsed: '2026-12-31T03:00:00Z' },
			{ repository: 'registry:5000/strategies/hello', lastUsed: '2026-12-31T02:00:00Z' }
		]
	);
});

test('a record without a repository is left out', () => {
	assert.deepEqual(usedRepositories([record('2026-12-31T00:00:00Z', '')]), []);
	assert.deepEqual(usedRepositories([]), []);
});
