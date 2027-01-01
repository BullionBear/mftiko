<script lang="ts">
	import {
		LOG_GAP_TEXT,
		LOG_RETRY_TEXT,
		LOG_TAILS,
		LOG_UNAVAILABLE_TEXT,
		sessionLogsExportURL
	} from '#lib/logtext.ts';
	import { SessionLogView } from '#lib/logview.svelte.ts';

	let { sessionId }: { sessionId: string } = $props();

	const logs = new SessionLogView();
	const pane = $derived(logs.stream === 'stdout' ? logs.stdout : logs.stderr);

	let box: HTMLDivElement | undefined = $state();
	let stick = true;

	// Reconnect only when the session, tail, follow switch, or retry changes.
	// Reading the panes here would reopen the stream on every line.
	$effect(() => {
		const id = sessionId;
		const tail = logs.tail;
		const follow = logs.follow;
		const attempt = logs.attempt;
		if (id === '') return;
		stick = true;
		return logs.connect(id, tail, follow, attempt);
	});

	function select(stream: 'stdout' | 'stderr'): void {
		logs.select(stream);
		stick = true;
	}

	function onScroll(): void {
		if (!box) return;
		stick = box.scrollHeight - box.scrollTop - box.clientHeight < 48;
	}

	$effect(() => {
		pane.rows.length;
		pane.partial;
		const el = box;
		if (!el || !stick) return;
		el.scrollTop = el.scrollHeight;
	});
</script>

<div class="tools">
	<div role="tablist" aria-label="Log stream">
		<button
			type="button"
			role="tab"
			id="log-tab-stdout"
			aria-selected={logs.stream === 'stdout'}
			aria-controls="log-panel"
			onclick={() => select('stdout')}>stdout</button
		>
		<button
			type="button"
			role="tab"
			id="log-tab-stderr"
			aria-selected={logs.stream === 'stderr'}
			aria-controls="log-panel"
			onclick={() => select('stderr')}>stderr</button
		>
	</div>
	<label for="log-tail">Lines</label>
	<select
		id="log-tail"
		value={String(logs.tail)}
		onchange={(event) => {
			const el = event.currentTarget;
			if (el instanceof HTMLSelectElement) logs.setTail(el.value);
		}}
	>
		{#each LOG_TAILS as n (n)}
			<option value={String(n)}>{n}</option>
		{/each}
	</select>
	<label class="check" for="log-follow">
		<input
			id="log-follow"
			type="checkbox"
			checked={logs.follow}
			onchange={(event) => {
				const el = event.currentTarget;
				if (el instanceof HTMLInputElement) logs.setFollow(el.checked);
			}}
		/>
		Follow
	</label>
	<a href={sessionLogsExportURL(sessionId)}>Download</a>
</div>

{#if logs.unavailable}
	<p class="status error" lang="zh-Hant" role="alert">
		{LOG_UNAVAILABLE_TEXT}
		<button type="button" onclick={() => logs.retry()}>{LOG_RETRY_TEXT}</button>
	</p>
{/if}
{#if logs.endText}
	<p class="status" lang="zh-Hant" role="status">{logs.endText}</p>
{/if}

<div
	class="log"
	id="log-panel"
	role="tabpanel"
	aria-labelledby={logs.stream === 'stdout' ? 'log-tab-stdout' : 'log-tab-stderr'}
	data-stream={logs.stream}
	tabindex="0"
	bind:this={box}
	onscroll={onScroll}
>
	{#each pane.rows as row (row.id)}
		{#if row.kind === 'gap'}
			<div class="gap">{LOG_GAP_TEXT}</div>
		{:else}
			<div class="line">{row.text}</div>
		{/if}
	{/each}
	{#if pane.partial !== ''}
		<div class="line">{pane.partial}</div>
	{/if}
</div>

<style>
	.tools {
		display: flex;
		flex-wrap: wrap;
		gap: 0.5rem 1rem;
		align-items: center;
		margin: 1rem 0 0.75rem;
	}

	.tools [role='tablist'] {
		display: flex;
		gap: 0.25rem;
	}

	.tools select {
		margin-left: -0.5rem;
	}

	p button {
		margin-left: 0.5rem;
	}

	/* A terminal: the one place, with pre, that is pure black. */
	.log {
		min-height: 8rem;
		max-height: 32rem;
		overflow: auto;
		padding: 1rem 1.25rem;
		background: var(--canvas-deep);
		border: 1px solid var(--hairline-strong);
		border-radius: var(--radius-lg);
		font-family: var(--mono);
		font-size: var(--text-sm);
		font-variant-ligatures: none;
		line-height: 1.5;
	}

	.line {
		min-height: 1.5em;
		white-space: pre-wrap;
		overflow-wrap: anywhere;
	}

	.gap {
		min-height: 1.5em;
		color: var(--warning);
	}
</style>
