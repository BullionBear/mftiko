<script lang="ts">
	import { page } from '$app/state';
	import AccessTokens from '#lib/AccessTokens.svelte';
	import Field from '#lib/Field.svelte';
	import { api, failureOf, isProblem, reasonFor, type AuthMethods, type Identity, type Problem } from '#lib/api.ts';
	import { consoleState } from '#lib/console.svelte.ts';
	import { oauthProblem, oauthStart } from '#lib/signin.ts';
	import { onMount } from 'svelte';

	let current = $state('');
	let next = $state('');
	let again = $state('');
	let againError = $state<string | undefined>(undefined);
	let problem = $state<Problem | null>(null);
	let formError = $state<string | null>(null);
	let saved = $state(false);
	let saving = $state(false);

	let methods = $state<AuthMethods | null>(null);
	let identities = $state<Identity[]>([]);
	let linksError = $state<string | null>(null);
	let busy = $state(false);

	const labelOf = (id: string) => methods?.providers.find((p) => p.id === id)?.label ?? id;
	// What can be linked, and what is linked at a provider the deployment no longer has.
	const rows = $derived([
		...(methods?.providers ?? []).map((p) => ({ id: p.id, offered: true, identity: identities.find((i) => i.provider === p.id) })),
		...identities.filter((i) => !methods?.providers.some((p) => p.id === i.provider)).map((i) => ({ id: i.provider, offered: false, identity: i }))
	]);
	const returned = $derived(oauthProblem(page.url.searchParams, labelOf));
	const linked = $derived(page.url.searchParams.get('linked'));

	onMount(loadLinks);

	async function loadLinks(): Promise<void> {
		linksError = null;
		try {
			const [m, i] = await Promise.all([api.GET('/auth/methods'), api.GET('/auth/identities')]);
			const failure = failureOf(m.error, m.response) ?? failureOf(i.error, i.response);
			if (failure || !m.data || !i.data) {
				linksError = failure?.message ?? 'Empty response';
				return;
			}
			methods = m.data;
			identities = i.data.items;
		} catch {
			linksError = 'API unreachable';
		}
	}

	async function unlink(provider: string): Promise<void> {
		busy = true;
		linksError = null;
		try {
			const result = await api.DELETE('/auth/identities/{provider}', { params: { path: { provider } } });
			// 404: it is gone already.
			const failure = result.response.status === 404 ? undefined : failureOf(result.error, result.response);
			if (failure) linksError = failure.message;
			else await loadLinks();
		} catch {
			linksError = 'API unreachable';
		} finally {
			busy = false;
		}
	}

	async function changePassword(event: SubmitEvent) {
		event.preventDefault();
		problem = null;
		formError = null;
		saved = false;
		againError = again !== next ? 'is not the same' : undefined;
		if (againError) return;
		saving = true;
		try {
			const result = await api.PUT('/auth/password', { body: { current_password: current, new_password: next } });
			const failure = failureOf(result.error, result.response);
			if (!failure) {
				current = next = again = '';
				saved = true;
				return;
			}
			problem = isProblem(result.error) ? result.error : null;
			if (!problem?.errors?.length) formError = failure.message;
		} catch {
			formError = 'API unreachable';
		} finally {
			saving = false;
		}
	}
</script>

<svelte:head>
	<title>Settings · mftiko</title>
</svelte:head>

<h1>Settings</h1>
<dl class="facts">
	<dt>Signed in as</dt>
	<dd>{consoleState.user?.name}</dd>
	<dt>Until</dt>
	<dd>{consoleState.user?.expires_at ? new Date(consoleState.user.expires_at).toLocaleString() : '—'}</dd>
</dl>

<h2>Password</h2>
<form onsubmit={changePassword}>
	<!-- For the browser's password manager: whose password this is. -->
	<input type="text" name="username" autocomplete="username" value={consoleState.user?.name ?? ''} readonly hidden />
	<Field
		label="Current password"
		name="current"
		type="password"
		autocomplete="current-password"
		bind:value={current}
		error={reasonFor(problem, '/current_password')}
	/>
	<Field label="New password" name="new" type="password" autocomplete="new-password" bind:value={next} error={reasonFor(problem, '/new_password')} />
	<Field label="New password again" name="again" type="password" autocomplete="new-password" bind:value={again} error={againError} />
	{#if formError}
		<p class="status error" role="alert">{formError}</p>
	{/if}
	{#if saved}
		<p class="status" role="status">Changed. Other browsers and the CLI are signed out. Access tokens still work: revoke any below that you do not know.</p>
	{/if}
	<button class="primary" type="submit" disabled={saving}>{saving ? 'Changing…' : 'Change password'}</button>
</form>

{#if linksError}
	<h2>Other ways to sign in</h2>
	<p class="status error" role="alert">{linksError}</p>
	<button type="button" onclick={loadLinks}>Retry</button>
{:else if rows.length > 0}
	<h2>Other ways to sign in</h2>
	{#if returned}
		<p class="status error" role="alert">{returned}</p>
	{:else if linked && identities.some((i) => i.provider === linked)}
		<p class="status" role="status">{labelOf(linked)} is linked. You can sign in with it now.</p>
	{/if}
	<ul>
		{#each rows as row (row.id)}
			<li>
				<span class="provider">{labelOf(row.id)}</span>
				{#if row.identity}
					<span class="label">{row.identity.label}</span>
					<button type="button" disabled={busy} onclick={() => unlink(row.id)}>Unlink</button>
				{:else}
					<span class="label status">Not linked</span>
					<a href={oauthStart(row.id, { link: true })} data-sveltekit-reload>Link</a>
				{/if}
			</li>
		{/each}
	</ul>
{/if}

<AccessTokens />

<style>
	form {
		display: flex;
		flex-direction: column;
		gap: 1rem;
		max-width: 24rem;
	}

	form p {
		margin: 0;
	}

	form button {
		align-self: flex-start;
	}

	ul {
		max-width: 32rem;
		margin: 0;
		padding: 0;
		list-style: none;
	}

	li {
		display: flex;
		gap: 0.75rem;
		align-items: center;
		min-height: 3.25rem;
		border-bottom: 1px solid var(--hairline-strong);
	}

	.provider {
		width: 6rem;
		color: var(--ink);
	}

	.label {
		flex: 1;
		overflow-wrap: anywhere;
	}
</style>
