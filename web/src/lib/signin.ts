// Signing in with Google or Discord (E26-D004). The API redirects back here with a reason when it did not work.

const REASONS: Record<string, (provider: string) => string> = {
	denied: (p) => `You did not allow the sign-in at ${p}.`,
	expired: () => 'That took too long, or it was started in another browser. Try again.',
	not_linked: (p) => `This ${p} account is not linked to a user. Sign in with your password, then link it in Settings.`,
	taken: (p) => `This ${p} account is linked to another user.`,
	provider: (p) => `${p} did not confirm who you are. Try again; the API log has the details.`,
	unavailable: () => 'The database did not answer. Try again in a moment.'
};

/** What went wrong, from the query of the page the API sent the browser to. */
export function oauthProblem(query: Pick<URLSearchParams, 'get'>, labelOf: (id: string) => string): string | null {
	const reason = query.get('error');
	if (reason === null) return null;
	const text = Object.hasOwn(REASONS, reason) ? REASONS[reason] : undefined;
	return text ? text(labelOf(query.get('provider') ?? '')) : 'The sign-in did not work. Try again.';
}

/** A page of the API and not of the console: link to it with data-sveltekit-reload. */
export function oauthStart(provider: string, options: { next?: string; link?: boolean }): string {
	const query = new URLSearchParams();
	if (options.link) query.set('link', 'true');
	if (options.next && options.next !== '/') query.set('next', options.next);
	const search = query.toString();
	return `/api/v1/auth/oauth/${encodeURIComponent(provider)}/start${search ? `?${search}` : ''}`;
}
