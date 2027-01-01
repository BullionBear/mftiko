<script lang="ts">
	import '@fontsource-variable/inter';
	import '@fontsource-variable/jetbrains-mono';
	import '../app.css';
	import favicon from '#lib/assets/favicon.svg';
	import { goto } from '$app/navigation';
	import { page } from '$app/state';
	import { consoleState } from '#lib/console.svelte.ts';
	import { pageStream } from '#lib/events.svelte.ts';
	import Icon, { type IconName } from '#lib/Icon.svelte';
	import { onMount } from 'svelte';
	import type { LayoutProps } from './$types';

	let { children }: LayoutProps = $props();

	/** `tab`: has a place in the tab bar of a narrow screen. That holds four and More, which has the others. */
	const nav: { href: string; label: string; icon: IconName; tab?: true }[] = [
		{ href: '/', label: 'Overview', icon: 'overview', tab: true },
		{ href: '/strategies', label: 'Strategies', icon: 'strategies' },
		{ href: '/sessions', label: 'Sessions', icon: 'sessions', tab: true },
		{ href: '/accounts', label: 'Accounts', icon: 'accounts', tab: true },
		{ href: '/agents', label: 'Agents', icon: 'agents' },
		{ href: '/market', label: 'Market', icon: 'market', tab: true },
		{ href: '/audit', label: 'Audit', icon: 'audit' }
	];
	const tabs = nav.filter((item) => item.tab);
	const others = nav.filter((item) => !item.tab);
	let more: HTMLElement | undefined = $state();

	function current(href: string, path: string): boolean {
		if (href === '/') return path === '/';
		return path === href || path.startsWith(`${href}/`);
	}

	onMount(() => {
		void consoleState.loadMe();
	});

	// Any 401 marks the session signed out; send the operator back after login (E10-D076).
	$effect(() => {
		if (consoleState.auth !== 'out') return;
		if (page.url.pathname === '/login') return;
		const next = page.url.pathname + page.url.search + page.url.hash;
		void goto(`/login?next=${encodeURIComponent(next)}`, { replaceState: true });
	});

	const liveLabel = $derived(
		pageStream.phase === 'open'
			? 'Live'
			: pageStream.phase === 'reconnecting'
				? 'Reconnecting…'
				: pageStream.phase === 'closed'
					? 'Disconnected'
					: ''
	);
</script>

<svelte:head>
	<link rel="icon" href={favicon} />
	<title>mftiko</title>
</svelte:head>

{#snippet link(item: (typeof nav)[number])}
	<a href={item.href} aria-current={current(item.href, page.url.pathname) ? 'page' : undefined} onclick={() => more?.hidePopover()}>
		<Icon name={item.icon} />
		<span>{item.label}</span>
	</a>
{/snippet}

{#if page.url.pathname === '/login'}
	{@render children()}
{:else if consoleState.auth === 'in'}
	<header class="top">
		<a class="brand" href="/">mftiko</a>
		<nav class="links" aria-label="Primary">
			{#each nav as item (item.href)}
				{@render link(item)}
			{/each}
		</nav>
		<div class="user">
			{#if liveLabel}
				<span class="state" data-tone={pageStream.phase === 'open' ? 'ok' : pageStream.phase === 'reconnecting' ? 'wait' : 'bad'}>{liveLabel}</span>
			{/if}
			<a class="me" href="/settings" aria-current={current('/settings', page.url.pathname) ? 'page' : undefined}>
				<Icon name="user" />
				<span>{consoleState.user?.name}</span>
			</a>
			<button type="button" class="logout" onclick={() => consoleState.logout()}>
				<Icon name="logout" />
				<span>Log out</span>
			</button>
		</div>
	</header>

	<!-- A narrow screen has this one in place of the links above. -->
	<nav class="tabs" aria-label="Primary">
		{#each tabs as item (item.href)}
			{@render link(item)}
		{/each}
		<button type="button" class:current={others.some((item) => current(item.href, page.url.pathname))} popovertarget="more">
			<Icon name="more" />
			<span>More</span>
		</button>
		<div id="more" popover bind:this={more}>
			{#each others as item (item.href)}
				{@render link(item)}
			{/each}
			<button type="button" onclick={() => consoleState.logout()}>
				<Icon name="logout" />
				<span>Log out</span>
			</button>
		</div>
	</nav>

	{#if consoleState.meError}
		<p class="banner error" role="alert">{consoleState.meError}</p>
	{/if}
	{#if consoleState.unavailableRegions.length > 0}
		<p class="banner" role="status">
			Unavailable regions: {consoleState.unavailableRegions.join(', ')}. Resources in those regions are missing from these results.
		</p>
	{/if}
	{#if consoleState.controllerAbsent}
		<p class="banner" lang="zh-Hant" role="status">狀態可能過期</p>
	{/if}

	<main>
		{@render children()}
	</main>
{:else if consoleState.meError}
	<main>
		<p class="status error" role="alert">{consoleState.meError}</p>
		<button type="button" onclick={() => consoleState.loadMe()}>Retry</button>
	</main>
{:else}
	<main>
		<p class="status">Loading…</p>
	</main>
{/if}

<style>
	.top {
		position: sticky;
		top: 0;
		z-index: 1;
		display: flex;
		gap: 1.5rem;
		align-items: center;
		min-height: 4rem;
		padding: 0 1.5rem;
		background: var(--canvas);
		border-bottom: 1px solid var(--hairline-strong);
	}

	.brand {
		color: var(--ink);
		font-size: 1.125rem;
		font-weight: 600;
		letter-spacing: -0.02em;
		text-decoration: none;
	}

	nav a {
		display: flex;
		gap: 0.5rem;
		align-items: center;
		color: var(--body);
		font-weight: 500;
		text-decoration: none;
		border-radius: var(--radius-sm);
	}

	nav a:hover {
		color: var(--ink);
	}

	nav a[aria-current='page'],
	.tabs > .current {
		color: var(--ink);
		background: var(--surface-raised);
	}

	.links {
		display: flex;
		gap: 0.125rem;
	}

	.links a {
		padding: 0.375rem 0.75rem;
	}

	.user {
		margin-left: auto;
		display: flex;
		gap: 1rem;
		align-items: center;
		min-width: 0;
	}

	.me {
		display: flex;
		gap: 0.375rem;
		align-items: center;
		min-width: 0;
		min-height: var(--control-height);
		color: var(--ink);
		text-decoration: none;
	}

	.me:hover {
		text-decoration: underline;
	}

	/* A long name is cut, so the bar stays one line. */
	.me span {
		overflow: hidden;
		text-overflow: ellipsis;
		white-space: nowrap;
	}

	.logout {
		gap: 0.5rem;
	}

	.tabs {
		display: none;
	}

	.banner {
		margin: 0;
		padding: 0.625rem 1.5rem;
		background: var(--warning-bg);
		color: var(--warning);
	}

	.banner.error {
		background: var(--danger-bg);
		color: var(--danger-fg);
	}

	main {
		max-width: 90rem;
		margin: 0 auto;
		padding: 2rem 1.5rem 4rem;
	}

	/* The names still fit in the bar; their icons do not. */
	@media (max-width: 76rem) {
		.links a {
			padding-inline: 0.5625rem;
		}

		.links :global(svg) {
			display: none;
		}
	}

	/* A tab bar at the bottom, in reach of a thumb: five places of one width. The bar on top scrolls away. */
	@media (max-width: 62rem) {
		.top {
			position: static;
			min-height: 3rem;
			padding: 0 1rem;
		}

		.links,
		.logout {
			display: none;
		}

		.tabs {
			position: fixed;
			inset: auto 0 0;
			z-index: 1;
			display: grid;
			grid-template-columns: repeat(5, minmax(0, 1fr));
			height: var(--tab-bar);
			padding: 0.25rem max(0.25rem, env(safe-area-inset-right)) calc(0.25rem + env(safe-area-inset-bottom)) max(0.25rem, env(safe-area-inset-left));
			background: var(--canvas);
			border-top: 1px solid var(--hairline-strong);
		}

		.tabs > a,
		.tabs > button {
			display: flex;
			flex-direction: column;
			gap: 0.125rem;
			justify-content: center;
			min-width: 0;
			min-height: 0;
			padding: 0;
			color: var(--muted);
			font-size: 0.6875rem;
			line-height: 1.25;
			outline-offset: -2px;
			/* The place lights up by itself. */
			-webkit-tap-highlight-color: transparent;
		}

		.tabs > button {
			background: none;
			border: 0;
			border-radius: var(--radius-sm);
		}

		.tabs > a[aria-current='page'],
		.tabs > .current,
		.tabs > button:has(+ :popover-open) {
			color: var(--ink);
		}

		.tabs > .current {
			background: var(--surface-raised);
		}

		.tabs > * > span {
			max-width: 100%;
			overflow: hidden;
			text-overflow: ellipsis;
			white-space: nowrap;
		}

		/* What More opens, above the bar. */
		#more {
			inset: auto 0.5rem calc(var(--tab-bar) + 0.5rem) auto;
			width: 14rem;
			margin: 0;
			padding: 0.5rem;
			background: var(--surface-raised);
			border: 1px solid var(--hairline-strong);
			border-radius: var(--radius-lg);
		}

		#more > a,
		#more > button {
			display: flex;
			gap: 0.75rem;
			justify-content: flex-start;
			width: 100%;
			min-height: 2.75rem;
			padding: 0 0.75rem;
			color: var(--ink);
			font-size: 0.9375rem;
		}

		#more > a[aria-current='page'] {
			background: var(--surface-strong);
			outline: 1px solid var(--hairline-strong);
		}

		#more > button {
			margin-top: 0.5rem;
			background: none;
			border: 0;
			border-top: 1px solid var(--hairline-strong);
			border-radius: 0;
		}

		.banner {
			padding-inline: 1rem;
		}

		main {
			padding: 1.25rem 1rem calc(var(--tab-bar) + 2rem);
		}
	}
</style>
