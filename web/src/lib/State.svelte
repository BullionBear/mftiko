<script lang="ts">
	import { toneOf, type StateValue } from '#lib/tone.ts';

	let { value }: { value: StateValue | undefined } = $props();
</script>

{#if value}<span class="state" data-tone={toneOf(value)}>{value}</span>{:else}—{/if}
