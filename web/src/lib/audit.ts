// What an audit entry says, in words (E26-D009). The API has the request; this knows what each one is for.
import type { AuditEntry } from './api';

export type Operation = {
	text: string;
	/** What it was done to, and its page. */
	target?: string;
	href?: string;
	/** The API key that an account was given, its first and last characters (E21-D088). */
	key?: string;
};

const PROVIDERS: Record<string, string> = { google: 'Google', discord: 'Discord' };
const providerOf = (id: string) => (Object.hasOwn(PROVIDERS, id) ? PROVIDERS[id] : id);

const callback = /^\/api\/v1\/auth\/oauth\/([^/]+)\/callback$/;

/** A string field of the request's body. */
function field(entry: Pick<AuditEntry, 'body'>, name: string): string | undefined {
	const body = entry.body;
	if (!body || typeof body !== 'object') return undefined;
	const value = (body as Record<string, unknown>)[name];
	return typeof value === 'string' && value !== '' ? value : undefined;
}

export function operationOf(entry: AuditEntry): Operation {
	const provider = callback.exec(entry.path)?.[1];
	if (provider !== undefined) {
		return { text: entry.detail === 'linked' ? `Link ${providerOf(provider)}` : 'Sign in' };
	}
	const parts = entry.path.replace(/^\/api\/v1\//, '').split('/');
	const session = (text: string): Operation =>
		entry.session_id ? { text, target: entry.session_id, href: `/sessions/${entry.session_id}` } : { text };
	const account = (text: string): Operation => {
		const name = field(entry, 'name');
		if (entry.api_id === undefined) return { text, target: name };
		// The API puts the key in detail; an update without one left the credentials as they were.
		const key = succeeded(entry) ? entry.detail : undefined;
		return { text, target: name ? `${name} (${entry.api_id})` : String(entry.api_id), href: `/accounts/${entry.api_id}`, key };
	};
	// "PUT accounts/*": the kind of resource, and what is done to it. Under auth the second part is the resource.
	const shape = parts[0] === 'auth' ? `auth/${parts[1]}` : parts.map((part, i) => (i === 1 ? '*' : part)).join('/');
	switch (`${entry.method} ${shape}`) {
		case 'POST auth/setup':
			return { text: 'Create the first user', target: field(entry, 'username') };
		case 'POST auth/login':
			return { text: entry.user ? 'Sign in' : 'Sign in as', target: entry.user ? undefined : (field(entry, 'username') ?? 'nobody') };
		case 'POST auth/logout':
			return { text: 'Sign out' };
		case 'PUT auth/password':
			return { text: 'Change password' };
		case 'DELETE auth/identities':
			return { text: `Unlink ${providerOf(parts[2] ?? '')}` };
		case 'POST auth/tokens':
			return { text: 'Create token', target: field(entry, 'name') };
		case 'DELETE auth/tokens':
			// The API puts the name in detail; the path has only the id.
			return { text: 'Revoke token', target: succeeded(entry) ? entry.detail : `#${parts[2]}` };
		case 'POST sessions':
			return session('Create session');
		case 'POST sessions/*/end':
			return session('End session');
		case 'DELETE sessions/*':
			return session('Delete session');
		case 'POST accounts':
			return account('Create account');
		case 'PUT accounts/*':
			return account('Update account');
		case 'DELETE accounts/*':
			return account('Delete account');
		case 'POST instances/*/retire':
			return { text: 'Retire agent', target: parts[1] };
	}
	return { text: `${entry.method} ${entry.path}` };
}

export function succeeded(entry: AuditEntry): boolean {
	if (callback.test(entry.path)) return entry.detail === 'signed_in' || entry.detail === 'linked';
	return entry.status < 400;
}

/** "OK", or what went wrong. */
export function resultOf(entry: AuditEntry): string {
	if (succeeded(entry)) return 'OK';
	const why = entry.detail?.replaceAll('_', ' ');
	if (entry.status < 400) return why ?? 'failed';
	return why ? `${entry.status} ${why}` : String(entry.status);
}

/** Who sent it, and with what. */
export function whoOf(entry: AuditEntry): { user: string; via: string } {
	switch (entry.auth) {
		case 'console':
			return { user: entry.user, via: 'Console' };
		case 'cli':
			return { user: entry.user, via: 'CLI' };
		case 'token':
			return { user: entry.user, via: `Token ${entry.token_name}` };
		case 'config':
			return { user: entry.user, via: 'Config token' };
	}
	// Signing in is what a request can do without being signed in. Another one with a name is of before the API kept auth.
	const provider = callback.exec(entry.path)?.[1];
	if (provider !== undefined) return { user: entry.user, via: providerOf(provider) };
	if (/\/auth\/(setup|login)$/.test(entry.path)) return { user: entry.user, via: 'Password' };
	return { user: entry.user, via: entry.user ? 'Not recorded' : 'Not signed in' };
}
