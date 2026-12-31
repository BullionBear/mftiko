<script lang="ts">
	// The tokens programs use (E26-D008). The API shows a new one once, so this keeps it only until it is put away.
	import CopyButton from './CopyButton.svelte';
	import Field from './Field.svelte';
	import { api, failureOf, isProblem, reasonFor, type AccessToken, type Problem } from './api';
	import { onMount } from 'svelte';

	let tokens = $state<AccessToken[] | null>(null);
	let configTokens = $state<string[]>([]);
	let listError = $state<string | null>(null);

	let name = $state('');
	let problem = $state<Problem | null>(null);
	let formError = $state<string | null>(null);
	let made = $state<{ name: string; token: string } | null>(null);
	let busy = $state(false);
	let confirming = $state<number | null>(null);

	onMount(load);

	async function load(): Promise<void> {
		listError = null;
		try {
			const result = await api.GET('/auth/tokens');
			const failure = failureOf(result.error, result.response);
			if (failure || !result.data) {
				listError = failure?.message ?? 'Empty response';
				return;
			}
			tokens = result.data.items;
			configTokens = result.data.config_tokens;
		} catch {
			listError = 'API unreachable';
		}
	}

	async function create(event: SubmitEvent) {
		event.preventDefault();
		problem = null;
		formError = null;
		busy = true;
		try {
			const result = await api.POST('/auth/tokens', { body: { name } });
			if (result.data) {
				made = { name: result.data.name, token: result.data.token };
				name = '';
				await load();
				return;
			}
			problem = isProblem(result.error) ? result.error : null;
			if (!problem?.errors?.length) formError = failureOf(result.error, result.response)?.message ?? 'Empty response';
		} catch {
			formError = 'API unreachable';
		} finally {
			busy = false;
		}
	}

	async function revoke(token: AccessToken): Promise<void> {
		busy = true;
		try {
			const result = await api.DELETE('/auth/tokens/{token_id}', { params: { path: { token_id: token.id } } });
			// 404: it is gone already.
			const failure = result.response.status === 404 ? undefined : failureOf(result.error, result.response);
			if (failure) {
				listError = failure.message;
				return;
			}
			confirming = null;
			if (made?.name === token.name) made = null;
			await load();
		} catch {
			listError = 'API unreachable';
		} finally {
			busy = false;
		}
	}

	const activity = (auth: 'token' | 'config', tokenName: string) => `/audit?${new URLSearchParams({ auth, token_name: tokenName })}`;
</script>

<h2>Access tokens</h2>
<p class="status">
	For programs, sent as <code>Authorization: Bearer</code>. A token can do what you can, except look after your password and tokens, and works until it is
	revoked.
</p>

{#if made}
	<div class="made" role="status">
		<p>Copy the token for <strong>{made.name}</strong> now. It is not shown again.</p>
		<p class="secret"><code>{made.token}</code> <CopyButton value={made.token} label="Copy the token" /></p>
		<button type="button" onclick={() => (made = null)}>Done</button>
	</div>
{/if}

<form onsubmit={create}>
	<Field label="Name" name="token-name" bind:value={name} error={reasonFor(problem, '/name')} />
	<button class="primary" type="submit" disabled={busy}>Create token</button>
</form>
{#if formError}
	<p class="status error" role="alert">{formError}</p>
{/if}

{#if listError}
	<p class="status error" role="alert">{listError}</p>
	<button type="button" onclick={load}>Retry</button>
{/if}
{#if tokens && tokens.length + configTokens.length > 0}
	<div class="scroll">
		<table class="data">
			<thead>
				<tr><th>Name</th><th>Created</th><th>Last used</th><th><span class="hidden">Actions</span></th></tr>
			</thead>
			<tbody>
				{#each tokens as token (token.id)}
					<tr>
						<td class="name">{token.name}</td>
						<td>{new Date(token.created_at).toLocaleString()}</td>
						<td>{token.last_used_at ? new Date(token.last_used_at).toLocaleString() : 'Never'}</td>
						<td class="actions">
							{#if confirming === token.id}
								<span role="group" aria-label="Confirm revoke {token.name}">
									Programs that use it stop working.
									<button type="button" class="danger" disabled={busy} onclick={() => revoke(token)}>Revoke</button>
									<button type="button" disabled={busy} onclick={() => (confirming = null)}>Cancel</button>
								</span>
							{:else}
								<a href={activity('token', token.name)}>Activity</a>
								<button type="button" aria-label="Revoke {token.name}" disabled={busy} onclick={() => (confirming = token.id)}>Revoke</button>
							{/if}
						</td>
					</tr>
				{/each}
				{#each configTokens as tokenName (tokenName)}
					<tr>
						<td class="name">{tokenName}</td>
						<td colspan="2" class="status">In the API config; change it there</td>
						<td class="actions"><a href={activity('config', tokenName)}>Activity</a></td>
					</tr>
				{/each}
			</tbody>
		</table>
	</div>
{/if}

<style>
	form {
		display: flex;
		flex-wrap: wrap;
		gap: 0.75rem;
		margin: 0.75rem 0;
	}

	/* Beside the input, below its label, with or without an error under it. */
	form button {
		align-self: flex-start;
		margin-top: 1.75rem;
	}

	.made {
		max-width: 44rem;
		margin: 0.75rem 0;
		padding: 0.5rem 0.75rem;
		border: 1px solid var(--accent);
		border-radius: var(--radius);
		background: var(--surface);
	}

	.secret code {
		font-family: var(--mono);
		overflow-wrap: anywhere;
	}

	.scroll {
		max-width: 60rem;
		overflow-x: auto;
	}

	.name {
		overflow-wrap: anywhere;
	}

	.actions {
		text-align: right;
	}

	.actions a {
		margin-right: 0.5rem;
	}

	.danger {
		color: var(--danger);
		border-color: var(--danger);
	}

	.hidden {
		position: absolute;
		width: 1px;
		height: 1px;
		overflow: hidden;
		clip-path: inset(50%);
	}
</style>
