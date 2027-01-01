<script lang="ts">
	import ExchangeMark from '#lib/ExchangeMark.svelte';
	import { exchangeOfFeed } from '#lib/exchanges.ts';

	let { feed }: { feed: string } = $props();

	const exchange = $derived(exchangeOfFeed(feed));
	/** After the topic's dot, where a narrow column breaks the line. */
	const ticker = $derived(feed.indexOf('.') + 1);
</script>

<span class="feed">
	{#if exchange}<ExchangeMark {exchange} />{/if}
	<span class="mono">{feed.slice(0, ticker)}<wbr />{feed.slice(ticker)}</span>
</span>

<style>
	.feed {
		display: inline-flex;
		gap: 0.5rem;
		align-items: center;
	}

	/* The row of a table lines up with the text, not with the mark. */
	.mono {
		align-self: baseline;
	}
</style>
