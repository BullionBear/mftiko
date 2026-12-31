import assert from 'node:assert/strict';
import { test } from 'node:test';
import { oauthProblem, oauthStart } from './src/lib/signin.ts';

const label = (id: string) => (id === 'google' ? 'Google' : 'the provider');

test('every reason the API gives has a sentence', () => {
	const seen = new Set<string>();
	for (const reason of ['denied', 'expired', 'not_linked', 'taken', 'provider', 'unavailable', 'something else', '__proto__']) {
		const text = oauthProblem(new URLSearchParams({ error: reason, provider: 'google' }), label);
		assert.ok(text);
		seen.add(text);
	}
	assert.equal(seen.size, 7);
	assert.equal(oauthProblem(new URLSearchParams('next=/x'), label), null);
});

test('the link to a provider', () => {
	assert.equal(oauthStart('google', {}), '/api/v1/auth/oauth/google/start');
	assert.equal(oauthStart('google', { next: '/' }), '/api/v1/auth/oauth/google/start');
	assert.equal(oauthStart('google', { next: '/sessions?a=b&c' }), '/api/v1/auth/oauth/google/start?next=%2Fsessions%3Fa%3Db%26c');
	assert.equal(oauthStart('discord', { link: true }), '/api/v1/auth/oauth/discord/start?link=true');
});
