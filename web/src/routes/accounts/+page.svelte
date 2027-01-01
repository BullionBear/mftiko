<script lang="ts">
	import ExchangeMark from '#lib/ExchangeMark.svelte';
	import FeedStatus from '#lib/FeedStatus.svelte';
	import { AccountFeed } from '#lib/live.svelte.ts';
	import { onMount } from 'svelte';

	const feed = new AccountFeed();

	onMount(() => {
		void feed.reload();
		return () => feed.cancel();
	});
</script>

<svelte:head>
	<title>Accounts · mftiko</title>
</svelte:head>

<div class="heading">
	<h1>Accounts</h1>
	<a class="button primary" href="/accounts/new">New account</a>
</div>
<FeedStatus loading={feed.loading} error={feed.error} empty={feed.items === null} onretry={() => feed.reload()} />

{#if feed.items && feed.items.length === 0 && !feed.loading}
	<p class="status">None.</p>
{:else if feed.items}
	<div class="scroll">
		<table class="data">
			<thead>
				<tr>
					<th>api_id</th>
					<th>Name</th>
					<th>Kind</th>
					<th>Exchange</th>
					<th>UID</th>
					<th>Deleted</th>
					<th>Referenced by</th>
				</tr>
			</thead>
			<tbody>
				{#each feed.items as account (account.api_id)}
					<tr>
						<td class="mono"><a href="/accounts/{account.api_id}">{account.api_id}</a></td>
						<td class="nowrap">
							{#if account.exchange}<ExchangeMark exchange={account.exchange} alone />{/if}
							{account.name}
						</td>
						<td>{account.kind}</td>
						<td>{account.exchange ?? '—'}</td>
						<td>{account.exch_account_uid ?? '—'}</td>
						<td>{account.deleted_at ?? '—'}</td>
						<td>
							{#if account.referenced_by.length === 0}
								—
							{:else}
								{#each account.referenced_by as id (id)}
									<a class="mono" href="/sessions/{id}">{id}</a>{' '}
								{/each}
							{/if}
						</td>
					</tr>
				{/each}
			</tbody>
		</table>
	</div>
{/if}
