<script lang="ts">
	// An exchange's mark (E10-D131). One without a file here, such as a third party's, gets its first two letters.
	const files = import.meta.glob<string>('./assets/exchanges/*.svg', { eager: true, query: '?url', import: 'default' });

	let {
		exchange,
		alone = false
	}: {
		/** As in an account's `exchange`: lower case. */
		exchange: string;
		/** No text beside it says the name, so the mark has to. */
		alone?: boolean;
	} = $props();

	const src = $derived(files[`./assets/exchanges/${exchange}.svg`]);
</script>

{#if src}
	<img {src} alt={alone ? exchange : ''} title={alone ? exchange : undefined} width="20" height="20" />
{:else}
	<span role={alone ? 'img' : undefined} aria-label={alone ? exchange : undefined} aria-hidden={alone ? undefined : 'true'} title={alone ? exchange : undefined}
		>{exchange.slice(0, 2).toUpperCase()}</span
	>
{/if}

<style>
	img,
	span {
		flex: none;
		width: 1.25rem;
		height: 1.25rem;
		vertical-align: -0.3rem;
	}

	span {
		/* Sits on the line as the image does, by its box and not by its letters. */
		contain: layout;
		display: inline-flex;
		align-items: center;
		justify-content: center;
		color: var(--ink);
		font-size: 0.625rem;
		font-weight: 600;
		background: var(--surface-strong);
		border: 1px solid var(--control);
		border-radius: 4px;
	}
</style>
