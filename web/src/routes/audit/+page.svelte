<script lang="ts">
	// When, who, with what, and what they did (E26-D009). The filter is in the URL, so Settings can link to one token's.
	import { goto } from '$app/navigation';
	import { page } from '$app/state';
	import { api, failureOf, type AuditEntry } from '#lib/api.ts';
	import { operationOf, resultOf, succeeded, whoOf } from '#lib/audit.ts';
	import { onMount } from 'svelte';

	const kinds = ['console', 'cli', 'token', 'config', 'none'] as const;
	type Kind = (typeof kinds)[number];

	let items = $state<AuditEntry[] | null>(null);
	let cursor = $state<string | undefined>(undefined);
	let error = $state<string | null>(null);
	let loading = $state(false);
	let open = $state<number | null>(null);
	let tokens = $state<{ auth: 'token' | 'config'; name: string }[]>([]);
	let latest = 0;

	const auth = $derived(kinds.find((kind) => kind === page.url.searchParams.get('auth')));
	const tokenName = $derived(page.url.searchParams.get('token_name') ?? undefined);
	const queryOf = (kind?: Kind, name?: string) => new URLSearchParams({ ...(kind && { auth: kind }), ...(name !== undefined && { token_name: name }) }).toString();
	const chosen = $derived(queryOf(auth, tokenName));

	const filters = $derived.by(() => {
		const list = [
			{ query: '', label: 'Everyone' },
			{ query: queryOf('console'), label: 'Console' },
			{ query: queryOf('cli'), label: 'CLI' },
			{ query: queryOf('token'), label: 'All tokens' },
			...tokens.filter((t) => t.auth === 'token').map((t) => ({ query: queryOf('token', t.name), label: `Token ${t.name}` })),
			{ query: queryOf('config'), label: 'All config tokens' },
			...tokens.filter((t) => t.auth === 'config').map((t) => ({ query: queryOf('config', t.name), label: `Config token ${t.name}` })),
			{ query: queryOf('none'), label: 'Sign-ins and not signed in' }
		];
		// A token that was revoked is in the audit still.
		if (!list.some((f) => f.query === chosen)) list.push({ query: chosen, label: `Token ${tokenName}` });
		return list;
	});

	onMount(async () => {
		try {
			const { data } = await api.GET('/auth/tokens');
			if (!data) return;
			tokens = [
				...data.items.map((t) => ({ auth: 'token' as const, name: t.name })),
				...data.config_tokens.map((name) => ({ auth: 'config' as const, name }))
			];
		} catch {
			// The filter has the kinds without them.
		}
	});

	function show(query: string): void {
		void goto(query ? `/audit?${query}` : '/audit', { reset: false });
	}

	$effect(() => {
		void load(auth, tokenName);
	});

	async function load(kind: Kind | undefined, name: string | undefined, after?: string): Promise<void> {
		const mine = ++latest;
		loading = true;
		error = null;
		if (!after) {
			items = null;
			cursor = undefined;
			open = null;
		}
		try {
			const result = await api.GET('/audit', { params: { query: { auth: kind, token_name: name, cursor: after, limit: 50 } } });
			if (mine !== latest) return;
			const failure = failureOf(result.error, result.response);
			if (failure || !result.data) {
				error = failure?.message ?? 'Empty response';
				return;
			}
			items = after ? [...(items ?? []), ...result.data.items] : result.data.items;
			cursor = result.data.next_cursor;
		} catch {
			if (mine === latest) error = 'API unreachable';
		} finally {
			if (mine === latest) loading = false;
		}
	}
</script>

<svelte:head>
	<title>Audit · mftiko</title>
</svelte:head>

<h1>Audit</h1>
<p class="status">Sign-ins and every change somebody made or tried to make. Reading is not listed.</p>

<div class="bar">
	<label for="who">Show</label>
	<select id="who" value={chosen} onchange={(event) => show(event.currentTarget.value)}>
		{#each filters as filter (filter.query)}
			<option value={filter.query}>{filter.label}</option>
		{/each}
	</select>
	<button type="button" disabled={loading} onclick={() => load(auth, tokenName)}>Refresh</button>
</div>

{#if items && items.length === 0}
	<p class="status">Nothing yet.</p>
{:else if items}
	<div class="scroll">
		<table class="data">
			<thead>
				<tr><th>Time</th><th>Who</th><th>With</th><th>Operation</th><th>Result</th><th><span class="hidden">Details</span></th></tr>
			</thead>
			<tbody>
				{#each items as entry (entry.id)}
					{@const who = whoOf(entry)}
					{@const operation = operationOf(entry)}
					<tr>
						<td class="time">{new Date(entry.at).toLocaleString()}</td>
						<td class="wrap">{who.user || '—'}</td>
						<td class="wrap">{who.via}</td>
						<td class="wrap">
							{operation.text}
							{#if operation.href}
								<a href={operation.href}>{operation.target}</a>
							{:else if operation.target}
								<strong>{operation.target}</strong>
							{/if}
						</td>
						<td class="wrap" class:failed={!succeeded(entry)}>{resultOf(entry)}</td>
						<td class="more">
							<button
								type="button"
								aria-expanded={open === entry.id}
								aria-label="Details of {operation.text}"
								onclick={() => (open = open === entry.id ? null : entry.id)}>{open === entry.id ? 'Hide' : 'Details'}</button
							>
						</td>
					</tr>
					{#if open === entry.id}
						<tr>
							<td colspan="6">
								<dl class="facts">
									<dt>Request</dt>
									<dd class="mono">{entry.method} {entry.path}</dd>
									<dt>Status</dt>
									<dd>{entry.status} in {entry.duration_ms.toFixed(1)} ms</dd>
									<dt>From</dt>
									<dd class="mono">{entry.remote_addr}</dd>
									<dt>Request ID</dt>
									<dd class="mono">{entry.request_id}</dd>
									{#if entry.body !== undefined || entry.body_truncated}
										<dt>Body</dt>
										<dd>
											{#if entry.body !== undefined}<pre>{JSON.stringify(entry.body, null, 2)}</pre>{/if}
											<span class="status">Passwords and keys are left out.{entry.body_truncated ? ' It was too large to keep whole.' : ''}</span>
										</dd>
									{/if}
								</dl>
							</td>
						</tr>
					{/if}
				{/each}
			</tbody>
		</table>
	</div>
{/if}

{#if error}
	<p class="status error" role="alert">{error}</p>
{/if}
{#if loading}
	<p class="status">Loading…</p>
{:else if cursor}
	<p><button type="button" onclick={() => load(auth, tokenName, cursor)}>Load more</button></p>
{/if}

<style>
	.bar {
		display: flex;
		flex-wrap: wrap;
		gap: 0.5rem;
		align-items: center;
		margin: 0.75rem 0;
	}

	select {
		font: inherit;
		color: var(--fg);
		background: var(--surface);
		border: 1px solid var(--border);
		border-radius: var(--radius);
		padding: 0.35rem 0.5rem;
		max-width: 100%;
	}

	.scroll {
		overflow-x: auto;
	}

	.time {
		white-space: nowrap;
	}

	.wrap {
		overflow-wrap: anywhere;
		min-width: 6rem;
	}

	.failed {
		color: var(--danger);
	}

	.more {
		text-align: right;
	}

	pre {
		margin: 0;
		max-height: 24rem;
		overflow: auto;
		font-family: var(--mono);
		font-size: 0.85em;
		white-space: pre-wrap;
		overflow-wrap: anywhere;
	}

	.hidden {
		position: absolute;
		width: 1px;
		height: 1px;
		overflow: hidden;
		clip-path: inset(50%);
	}
</style>
