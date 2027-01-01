<script lang="ts">
	import FeedStatus from '#lib/FeedStatus.svelte';
	import State from '#lib/State.svelte';
	import { openPageStream } from '#lib/events.svelte.ts';
	import { InstanceFeed, SessionFeed } from '#lib/live.svelte.ts';
	import { onMount } from 'svelte';

	const sessions = new SessionFeed();
	const instances = new InstanceFeed();

	onMount(() => {
		const stopSessions = sessions.watch();
		const stopInstances = instances.watch();
		const stopStream = openPageStream(['sessions', 'instances']);
		void sessions.reload();
		void instances.reload();
		return () => {
			stopStream();
			stopSessions();
			stopInstances();
			sessions.cancel();
			instances.cancel();
		};
	});

	const planes = $derived.by(() => {
		const counts = {
			sts: { n: 0, up: 0 },
			md: { n: 0, up: 0 },
			td: { n: 0, up: 0 }
		};
		for (const instance of instances.items ?? []) {
			counts[instance.plane].n += 1;
			if (instance.region_available) counts[instance.plane].up += 1;
		}
		return counts;
	});

	const failing = $derived(
		(sessions.items ?? []).filter(
			(session) =>
				session.status?.phase === 'failed' ||
				session.dependencies.some((dependency) => dependency.state === 'rejected' || dependency.state === 'dead')
		)
	);

	function reload() {
		void sessions.reload();
		void instances.reload();
	}
</script>

<svelte:head>
	<title>Overview · mftiko</title>
</svelte:head>

<h1>Overview</h1>
<FeedStatus
	loading={sessions.loading || instances.loading}
	error={sessions.error ?? instances.error}
	empty={sessions.items === null || instances.items === null}
	onretry={reload}
/>

<div class="top">
	{#if instances.controller}
		<section>
			<h2>Controller</h2>
			<div class="card">
				<dl class="facts">
					<dt>Present</dt>
					<dd>
						<span class="state" data-tone={instances.controller.present ? 'ok' : 'bad'}>{instances.controller.present ? 'yes' : 'no'}</span>
					</dd>
					<dt>Home region</dt>
					<dd>{instances.controller.home_region}</dd>
					<dt>Release</dt>
					<dd>{instances.controller.agent?.release ?? '—'}</dd>
				</dl>
			</div>
		</section>
	{/if}

	{#if instances.items}
		<section>
			<h2>Planes</h2>
			<div class="scroll">
				<table class="data">
					<thead>
						<tr>
							<th>Plane</th>
							<th>Instances</th>
							<th>Regions up</th>
						</tr>
					</thead>
					<tbody>
						{#each ['sts', 'md', 'td'] as const as plane (plane)}
							<tr>
								<td><a href={plane === 'md' ? '/market' : '/agents'}>{plane}</a></td>
								<td>{planes[plane].n}</td>
								<td>
									{#if planes[plane].n === 0}
										0
									{:else}
										<span class="state" data-tone={planes[plane].up === planes[plane].n ? 'ok' : 'bad'}>{planes[plane].up}</span>
									{/if}
								</td>
							</tr>
						{/each}
					</tbody>
				</table>
			</div>
		</section>
	{/if}
</div>

{#if sessions.items}
	<h2>Sessions</h2>
	<p>
		<a href="/sessions">{sessions.items.length}</a> in the mirror.
		{failing.length === 0 ? 'No failed sessions.' : `${failing.length} failed or rejected.`}
	</p>
	{#if failing.length > 0}
		<div class="scroll">
			<table class="data">
				<thead>
					<tr>
						<th>Session</th>
						<th>Name</th>
						<th>Phase</th>
						<th>Reason</th>
					</tr>
				</thead>
				<tbody>
					{#each failing as session (session.id)}
						<tr>
							<td><a class="mono" href="/sessions/{session.id}">{session.id}</a></td>
							<td class="nowrap">{session.spec.name}</td>
							<td><State value={session.status?.phase} /></td>
							<td>
								{session.dependencies.find(
									(dependency) => dependency.state === 'rejected' || dependency.state === 'dead'
								)?.reason ?? session.status?.reason ?? '—'}
							</td>
						</tr>
					{/each}
				</tbody>
			</table>
		</div>
	{/if}
{/if}

<style>
	.top {
		display: grid;
		gap: 0 1.5rem;
	}

	@media (min-width: 60rem) {
		.top {
			grid-template-columns: 1fr 1fr;
		}
	}

	.top h2 {
		margin-top: 0.5rem;
	}

	section + section {
		margin-top: 1.5rem;
	}

	@media (min-width: 60rem) {
		section + section {
			margin-top: 0;
		}
	}
</style>
