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

	const nav: { href: string; label: string; icon: IconName }[] = [
		{ href: '/', label: 'Overview', icon: 'overview' },
		{ href: '/strategies', label: 'Strategies', icon: 'strategies' },
		{ href: '/sessions', label: 'Sessions', icon: 'sessions' },
		{ href: '/accounts', label: 'Accounts', icon: 'accounts' },
		{ href: '/agents', label: 'Agents', icon: 'agents' },
		{ href: '/market', label: 'Market', icon: 'market' },
		{ href: '/audit', label: 'Audit', icon: 'audit' }
	];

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

	// The links scroll sideways where they do not fit, such as with large text; keep the current one in view.
	let links: HTMLElement | undefined = $state();
	$effect(() => {
		if (page.url.pathname) links?.querySelector('[aria-current]')?.scrollIntoView({ block: 'nearest', inline: 'center' });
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

{#if page.url.pathname === '/login'}
	{@render children()}
{:else if consoleState.auth === 'in'}
	<header class="top">
		<a class="brand" href="/">mftiko</a>
		<nav aria-label="Primary" bind:this={links}>
			{#each nav as item (item.href)}
				<a href={item.href} aria-current={current(item.href, page.url.pathname) ? 'page' : undefined}>
					<Icon name={item.icon} />
					{item.label}
				</a>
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

	nav {
		display: flex;
		gap: 0.125rem;
	}

	nav a {
		display: flex;
		gap: 0.5rem;
		align-items: center;
		padding: 0.375rem 0.75rem;
		color: var(--body);
		font-weight: 500;
		text-decoration: none;
		border-radius: var(--radius-sm);
	}

	nav a:hover {
		color: var(--ink);
	}

	nav a[aria-current='page'] {
		color: var(--ink);
		background: var(--surface-raised);
	}

	.user {
		margin-left: auto;
		display: flex;
		gap: 1rem;
		align-items: center;
	}

	.me {
		display: flex;
		gap: 0.375rem;
		align-items: center;
		min-height: var(--control-height);
		color: var(--ink);
		text-decoration: none;
	}

	.me:hover {
		text-decoration: underline;
	}

	.logout {
		gap: 0.5rem;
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

	/* A line of its own for the links, each an icon over its name. Only that line stays when the page scrolls. */
	@media (max-width: 68rem) {
		.top {
			top: -3rem;
			flex-wrap: wrap;
			gap: 0 1rem;
			padding: 0 1rem;
		}

		.brand,
		.user {
			display: flex;
			align-items: center;
			height: 3rem;
		}

		nav {
			order: 1;
			/* Grows into the margins. */
			flex: 1 0 100%;
			margin: 0 -0.75rem;
			padding-bottom: 0.25rem;
			overflow-x: auto;
		}

		nav a {
			flex: 1 0 auto;
			flex-direction: column;
			gap: 0.125rem;
			justify-content: center;
			min-height: 3rem;
			padding: 0.25rem 0.125rem;
			font-size: 0.6875rem;
			line-height: 1.25;
			/* Inside the line, which clips what is outside. */
			outline-offset: -2px;
		}

		.logout {
			min-width: var(--control-height);
			padding: 0;
			background: none;
			border: 0;
		}

		.logout span {
			position: absolute;
			width: 1px;
			height: 1px;
			overflow: hidden;
			clip-path: inset(50%);
		}

		.user {
			flex: 1 1 0;
			justify-content: flex-end;
			gap: 0.75rem;
			min-width: 0;
			margin-right: -0.5rem;
		}

		/* A long name is cut, so this line stays one line. */
		.me {
			min-width: 0;
		}

		.me span {
			overflow: hidden;
			text-overflow: ellipsis;
			white-space: nowrap;
		}

		.banner {
			padding-inline: 1rem;
		}

		main {
			padding: 1.25rem 1rem 3rem;
		}
	}
</style>
