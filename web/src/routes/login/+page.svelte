<script lang="ts">
	import { goto } from '$app/navigation';
	import { page } from '$app/state';
	import Field from '#lib/Field.svelte';
	import { api, failureOf, isProblem, reasonFor, safeNext, type AuthMethods, type Problem } from '#lib/api.ts';
	import { consoleState } from '#lib/console.svelte.ts';
	import { oauthProblem, oauthStart } from '#lib/signin.ts';
	import { onMount, tick } from 'svelte';

	let methods = $state<AuthMethods | null>(null);
	let loadError = $state<string | null>(null);
	let username = $state('');
	let password = $state('');
	let again = $state('');
	let againError = $state<string | undefined>(undefined);
	let problem = $state<Problem | null>(null);
	let formError = $state<string | null>(null);
	let submitting = $state(false);

	const next = $derived(safeNext(page.url.searchParams.get('next')));
	// Nobody has a user yet: the same form makes the first one (E26-D001).
	const setup = $derived(methods?.setup_required ?? false);
	const providers = $derived(setup ? [] : (methods?.providers ?? []));
	const returned = $derived(
		oauthProblem(page.url.searchParams, (id) => methods?.providers.find((p) => p.id === id)?.label ?? 'the provider')
	);

	onMount(load);

	$effect(() => {
		if (consoleState.auth === 'in') void goto(next, { replaceState: true });
	});

	async function load(): Promise<void> {
		loadError = null;
		try {
			const result = await api.GET('/auth/methods');
			const failure = failureOf(result.error, result.response);
			if (failure || !result.data) {
				loadError = failure?.message ?? 'Empty response';
				return;
			}
			methods = result.data;
		} catch {
			loadError = 'API unreachable';
			return;
		}
		await tick();
		document.getElementById('username')?.focus();
	}

	async function submit(event: SubmitEvent) {
		event.preventDefault();
		problem = null;
		formError = null;
		againError = setup && again !== password ? 'is not the same' : undefined;
		if (againError) return;
		submitting = true;
		try {
			const result = await api.POST(setup ? '/auth/setup' : '/auth/login', { body: { username, password } });
			if (result.response.status === 204) {
				password = again = '';
				await consoleState.loadMe();
				if (consoleState.auth === 'in') await goto(next, { replaceState: true });
				else formError = consoleState.meError ?? 'The browser did not keep the session cookie. Open the console over HTTPS, or on localhost.';
				return;
			}
			if (result.response.status === 409) {
				// Somebody else was first.
				await load();
			}
			const failure = failureOf(result.error, result.response);
			problem = isProblem(result.error) ? result.error : null;
			if (!problem?.errors?.length) formError = failure?.message ?? `HTTP ${result.response.status}`;
		} catch {
			formError = 'API unreachable';
		} finally {
			submitting = false;
		}
	}
</script>

<svelte:head>
	<title>{setup ? 'Set up' : 'Sign in'} · mftiko</title>
</svelte:head>

<main class="card">
	<h1>{setup ? 'Set up mftiko' : 'Sign in to mftiko'}</h1>
	{#if loadError}
		<p class="status error" role="alert">{loadError}</p>
		<button type="button" onclick={load}>Retry</button>
	{:else if !methods || consoleState.auth === 'in' || (consoleState.auth === 'unknown' && !consoleState.meError)}
		<p class="status">Loading…</p>
	{:else}
		{#if setup}
			<p class="status">Choose the username and password you will sign in with.</p>
		{/if}
		{#if returned && !formError}
			<p class="status error" role="alert">{returned}</p>
		{/if}
		<form onsubmit={submit}>
			<Field label="Username" name="username" autocomplete="username" bind:value={username} error={reasonFor(problem, '/username')} />
			<Field
				label="Password"
				name="password"
				type="password"
				autocomplete={setup ? 'new-password' : 'current-password'}
				bind:value={password}
				error={reasonFor(problem, '/password')}
			/>
			{#if setup}
				<Field label="Password again" name="again" type="password" autocomplete="new-password" bind:value={again} error={againError} />
				<p class="status">At least 12 characters.</p>
			{/if}
			{#if formError}
				<p class="status error" role="alert">{formError}</p>
			{/if}
			{#if consoleState.meError && !formError}
				<p class="status error" role="alert">{consoleState.meError}</p>
			{/if}
			<button class="primary" type="submit" disabled={submitting}>
				{#if setup}
					{submitting ? 'Creating…' : 'Create and sign in'}
				{:else}
					{submitting ? 'Signing in…' : 'Sign in'}
				{/if}
			</button>
		</form>
		{#if providers.length > 0}
			<div class="or"><span>or</span></div>
			<div class="providers">
				{#each providers as provider (provider.id)}
					<a class="button" href={oauthStart(provider.id, { next })} data-sveltekit-reload>Continue with {provider.label}</a>
				{/each}
			</div>
		{/if}
	{/if}
</main>

<style>
	.card {
		max-width: 22rem;
		margin: 4rem auto;
		padding: 1.5rem;
		background: var(--surface);
		border: 1px solid var(--border);
		border-radius: var(--radius);
	}

	form,
	.providers {
		display: flex;
		flex-direction: column;
		gap: 0.75rem;
	}

	form {
		margin-top: 1rem;
	}

	form p {
		margin: 0;
	}

	.or {
		display: flex;
		align-items: center;
		gap: 0.75rem;
		margin: 1rem 0;
		color: var(--muted);
		font-size: 0.9rem;
	}

	.or::before,
	.or::after {
		content: '';
		flex: 1;
		border-top: 1px solid var(--border);
	}

	.button {
		padding: 0.35rem 0.7rem;
		border: 1px solid var(--border);
		border-radius: var(--radius);
		color: var(--fg);
		text-align: center;
		text-decoration: none;
	}
</style>
