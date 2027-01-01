<script lang="ts">
	// The repositories of past sessions (E10-D129), or the tags of the one in the URL (E10-D121).
	import { goto } from '$app/navigation';
	import { page } from '$app/state';
	import { api, collectPages, reasonFor, type StrategyTag } from '#lib/api.ts';
	import FeedStatus from '#lib/FeedStatus.svelte';
	import Field from '#lib/Field.svelte';
	import { RepositoryFeed } from '#lib/live.svelte.ts';

	const used = new RepositoryFeed();
	const chosen = $derived(page.url.searchParams.get('repository')?.trim() ?? '');

	let repository = $state('');
	let items = $state<StrategyTag[] | null>(null);
	let latest = $state<StrategyTag | null>(null);
	let loading = $state(false);
	let error = $state<string | null>(null);
	/** Why the API does not take this repository, such as one that is no longer allowed. */
	let refused = $state<string | undefined>(undefined);
	let gen = 0;

	$effect(() => {
		repository = chosen;
		refused = undefined;
		// A lookup this leaves behind does not finish.
		loading = false;
		if (chosen === '') void used.reload();
		else void lookup(chosen);
		return () => {
			gen += 1;
			used.cancel();
		};
	});

	const hrefOf = (repo: string) => `/strategies?${new URLSearchParams({ repository: repo })}`;

	function submit(event: SubmitEvent): void {
		event.preventDefault();
		const repo = repository.trim();
		// The same URL again is not a navigation.
		if (repo !== '' && repo === chosen) void lookup(repo);
		else void goto(repo === '' ? '/strategies' : hrefOf(repo));
	}

	async function lookup(repo: string): Promise<void> {
		const mine = ++gen;
		loading = true;
		error = null;
		refused = undefined;
		items = null;
		latest = null;
		const result = await collectPages<StrategyTag>((cursor) =>
			api.GET('/strategies', {
				params: {
					query: cursor ? { repository: repo, limit: 100, cursor } : { repository: repo, limit: 100 }
				}
			})
		);
		if (mine !== gen) return;
		loading = false;
		if (result.failure) {
			refused = reasonFor(result.failure.problem, '/repository');
			if (result.failure.status !== 401 && !refused) error = result.failure.message;
			return;
		}
		items = result.items;
		latest = result.latest ?? null;
	}

	function marked(tag: StrategyTag): boolean {
		return latest !== null && tag.digest === latest.digest;
	}
</script>

<svelte:head>
	<title>Strategies · mftiko</title>
</svelte:head>

{#if chosen !== ''}
	<p class="crumb"><a href="/strategies">Strategies</a></p>
{/if}
<h1>{chosen === '' ? 'Strategies' : 'Strategy tags'}</h1>
<form onsubmit={submit}>
	<Field label="Repository" name="repository" placeholder="ghcr.io/acme/md_watch" bind:value={repository} error={refused} />
	<button class="primary" type="submit" disabled={loading}>Look up</button>
</form>

{#if chosen === ''}
	<p class="status">Strategies that sessions were made from. Look up one that has never run by its repository.</p>
	<FeedStatus loading={used.loading} error={used.error} empty={used.items === null} onretry={() => used.reload()} />
	{#if used.items && used.items.length === 0}
		<p class="status">None.</p>
	{:else if used.items}
		<div class="scroll">
			<table class="data">
				<thead>
					<tr>
						<th>Repository</th>
						<th>Last session</th>
					</tr>
				</thead>
				<tbody>
					{#each used.items as item (item.repository)}
						<tr>
							<td class="mono repository"><a href={hrefOf(item.repository)}>{item.repository}</a></td>
							<td>{new Date(item.lastUsed).toLocaleString()}</td>
						</tr>
					{/each}
				</tbody>
			</table>
		</div>
	{/if}
	{#if used.partial}
		<p class="status">From the latest {RepositoryFeed.RECORDS} sessions.</p>
	{/if}
{:else if error}
	<p class="status error" role="alert">{error}</p>
{:else if loading}
	<p class="status">Loading…</p>
{:else if items && items.length === 0}
	<p class="status">No tags.</p>
{:else if items}
	<p class="status mono repository">{chosen}</p>
	{#if latest}
		<p class="status">Latest <span class="mono">{latest.tag}</span> <span class="mono">{latest.digest}</span></p>
	{/if}
	<div class="scroll">
		<table class="data">
			<thead>
				<tr>
					<th>Tag</th>
					<th>Digest</th>
					<th>Latest</th>
				</tr>
			</thead>
			<tbody>
				{#each items as tag (tag.tag)}
					<tr>
						<td>{tag.tag}</td>
						<td class="mono">{tag.digest}</td>
						<td>{marked(tag) ? 'latest' : ''}</td>
					</tr>
				{/each}
			</tbody>
		</table>
	</div>
{/if}

<style>
	form {
		display: flex;
		flex-direction: column;
		gap: 0.75rem;
		max-width: 46rem;
		margin-bottom: 1.5rem;
	}

	form button {
		align-self: flex-start;
	}

	.repository {
		overflow-wrap: anywhere;
	}
</style>
