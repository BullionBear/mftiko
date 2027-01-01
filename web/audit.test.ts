import assert from 'node:assert/strict';
import { test } from 'node:test';
import type { AuditEntry } from './src/lib/api.ts';
import { operationOf, resultOf, whoOf } from './src/lib/audit.ts';

function entry(method: string, path: string, more: Partial<AuditEntry> = {}): AuditEntry {
	return {
		id: 1,
		at: '2026-12-31T00:00:00Z',
		user: 'yite',
		auth: 'console',
		method,
		path: `/api/v1${path}`,
		status: 200,
		duration_ms: 1,
		request_id: 'r',
		remote_addr: '127.0.0.1:1',
		body_truncated: false,
		...more
	};
}

test('every operation of the API has words', () => {
	const said = (e: AuditEntry) => {
		const { text, target, href, key } = operationOf(e);
		return [text, target, href, key].filter(Boolean).join(' | ');
	};
	const nobody = { user: '', auth: undefined };
	for (const [e, want] of [
		[entry('POST', '/auth/setup', { auth: undefined, body: { username: 'yite' } }), 'Create the first user | yite'],
		[entry('POST', '/auth/login', { auth: undefined, body: { username: 'yite' } }), 'Sign in'],
		[entry('POST', '/auth/login', { ...nobody, status: 401, body: { username: 'root' } }), 'Sign in as | root'],
		[entry('POST', '/auth/logout'), 'Sign out'],
		[entry('PUT', '/auth/password'), 'Change password'],
		[entry('GET', '/auth/oauth/google/callback', { status: 302, detail: 'signed_in' }), 'Sign in'],
		[entry('GET', '/auth/oauth/discord/callback', { status: 302, detail: 'linked' }), 'Link Discord'],
		[entry('DELETE', '/auth/identities/google', { status: 204 }), 'Unlink Google'],
		[entry('POST', '/auth/tokens', { status: 201, body: { name: 'pms' } }), 'Create token | pms'],
		[entry('DELETE', '/auth/tokens/7', { status: 204, detail: 'pms' }), 'Revoke token | pms'],
		[entry('DELETE', '/auth/tokens/7', { status: 404, detail: 'not found' }), 'Revoke token | #7'],
		[entry('POST', '/sessions', { status: 201, session_id: 'ab12cd' }), 'Create session | ab12cd | /sessions/ab12cd'],
		[entry('POST', '/sessions', { status: 400 }), 'Create session'],
		[entry('POST', '/sessions/ab12cd/end', { session_id: 'ab12cd' }), 'End session | ab12cd | /sessions/ab12cd'],
		[entry('DELETE', '/sessions/ab12cd', { session_id: 'ab12cd' }), 'Delete session | ab12cd | /sessions/ab12cd'],
		[entry('POST', '/accounts', { status: 201, api_id: 42, body: { name: 'desk' } }), 'Create account | desk (42) | /accounts/42'],
		[entry('POST', '/accounts', { status: 201, api_id: 42, detail: 'vmPU…X9q4' }), 'Create account | 42 | /accounts/42 | vmPU…X9q4'],
		[entry('PUT', '/accounts/42', { api_id: 42, body: {} }), 'Update account | 42 | /accounts/42'],
		[entry('PUT', '/accounts/42', { api_id: 42, body: {}, detail: 'vmPU…X9q4' }), 'Update account | 42 | /accounts/42 | vmPU…X9q4'],
		[entry('PUT', '/accounts/42', { api_id: 42, body: {}, status: 409, detail: 'revision conflict' }), 'Update account | 42 | /accounts/42'],
		[entry('DELETE', '/accounts/42', { api_id: 42 }), 'Delete account | 42 | /accounts/42'],
		[entry('POST', '/instances/sts-1/retire'), 'Retire agent | sts-1'],
		[entry('PATCH', '/new/thing'), 'PATCH /api/v1/new/thing']
	] as const) {
		assert.equal(said(e), want);
	}
});

test('the result', () => {
	assert.equal(resultOf(entry('POST', '/sessions', { status: 201 })), 'OK');
	assert.equal(resultOf(entry('POST', '/sessions', { status: 400, detail: 'invalid request' })), '400 invalid request');
	assert.equal(resultOf(entry('POST', '/sessions', { status: 500 })), '500');
	// The callback is a redirect whatever happened.
	assert.equal(resultOf(entry('GET', '/auth/oauth/google/callback', { status: 302, detail: 'signed_in' })), 'OK');
	assert.equal(resultOf(entry('GET', '/auth/oauth/google/callback', { status: 302, detail: 'not_linked' })), 'not linked');
});

test('who it was', () => {
	const who = (more: Partial<AuditEntry>, path = '/sessions') => {
		const { user, via } = whoOf(entry('POST', path, more));
		return `${user}/${via}`;
	};
	assert.equal(who({}), 'yite/Console');
	assert.equal(who({ auth: 'cli' }), 'yite/CLI');
	assert.equal(who({ auth: 'token', token_name: 'pms' }), 'yite/Token pms');
	assert.equal(who({ user: 'pms', auth: 'config', token_name: 'pms' }), 'pms/Config token');
	assert.equal(who({ auth: undefined }, '/auth/login'), 'yite/Password');
	assert.equal(who({ user: '', auth: undefined }, '/auth/login'), '/Password');
	assert.equal(who({ auth: undefined }, '/auth/oauth/google/callback'), 'yite/Google');
	assert.equal(who({ user: '', auth: undefined }), '/Not signed in');
	assert.equal(who({ auth: undefined }), 'yite/Not recorded');
});
