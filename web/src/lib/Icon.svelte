<script lang="ts" module>
	// Our own line icons on a 24px grid (E10-D131). The text beside one, or its button's label, says what it is.
	const paths = {
		overview: 'M4 4h6.5v6.5H4zM13.5 4H20v6.5h-6.5zM4 13.5h6.5V20H4zM13.5 13.5H20V20h-6.5z',
		strategies: 'M8 7l-5 5 5 5M16 7l5 5-5 5M13.5 5l-3 14',
		sessions: 'M21 12a9 9 0 1 1-18 0 9 9 0 0 1 18 0zM10 8.5v7l5.5-3.5z',
		accounts: 'M12 16a4.5 4.5 0 1 1-9 0 4.5 4.5 0 0 1 9 0zM10.7 12.8L20 3.5M16 7.5l3.5 3.5',
		agents: 'M4 4h16v6.5H4zM4 13.5h16V20H4zM7.5 7.25h1M7.5 16.75h1',
		market: 'M7.5 3v4M7.5 15v4M5 7h5v8H5zM16.5 5v4M16.5 17v4M14 9h5v8h-5z',
		audit: 'M6 3h8.5L19 7.5V21H6zM14 3v5h5M9.5 12.5h6M9.5 16.5h6',
		more: 'M6 12a1 1 0 1 1-2 0 1 1 0 0 1 2 0zM13 12a1 1 0 1 1-2 0 1 1 0 0 1 2 0zM20 12a1 1 0 1 1-2 0 1 1 0 0 1 2 0z',
		user: 'M16 8a4 4 0 1 1-8 0 4 4 0 0 1 8 0zM4.5 21c0-4 3.3-6.5 7.5-6.5s7.5 2.5 7.5 6.5',
		logout: 'M10 4H5v16h5M15.5 7.5L20 12l-4.5 4.5M20 12H10',
		copy: 'M9 9h11v11H9zM5.5 15H4V4h11v1.5',
		check: 'M5 12.5l4.5 4.5L19 7.5'
	} as const;

	export type IconName = keyof typeof paths;
</script>

<script lang="ts">
	let { name }: { name: IconName } = $props();
</script>

<svg viewBox="0 0 24 24" aria-hidden="true"><path d={paths[name]} /></svg>

<style>
	svg {
		flex: none;
		width: 1.125rem;
		height: 1.125rem;
		fill: none;
		stroke: currentColor;
		stroke-width: 1.75;
		stroke-linecap: round;
		stroke-linejoin: round;
	}
</style>
