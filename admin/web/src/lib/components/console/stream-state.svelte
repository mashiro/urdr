<!-- A stream's state at a version, as the application folds its events, and
what that version's event changed in it, read when asked. Only the
application's admin server can. -->
<script lang="ts">
	import BoxIcon from '@lucide/svelte/icons/box';
	import Failure from '#lib/components/console/failure.svelte';
	import { Button } from '#lib/components/ui/button/index.js';
	import * as Table from '#lib/components/ui/table/index.js';
	import { admin, count } from '#lib/api.js';
	import { diff, type Change } from '#lib/diff.js';
	import JsonView from './json-view.svelte';

	let { streamType, streamId, version }: { streamType: string; streamId: string; version: bigint } = $props();

	let folded = $state<string>();
	let changes = $state.raw<Change[]>([]);
	let whole = $state(false);
	let error = $state.raw<unknown>();
	let loading = $state(false);

	async function load() {
		loading = true;
		error = undefined;
		try {
			const res = await admin.getStreamState({ streamType, streamId, version });
			folded = res.json;
			changes = diff(res.previousJson, res.json);
		} catch (err) {
			error = err;
		} finally {
			loading = false;
		}
	}
</script>

<div class="flex flex-col gap-2">
	{#if folded === undefined}
		<div>
			<Button variant="outline" size="sm" disabled={loading} onclick={load}>
				<BoxIcon />{loading ? 'Reading the state' : `Show what version ${count(version)} changed`}
			</Button>
		</div>
	{:else}
		<p class="text-muted-foreground text-xs">
			{#if version === 1n}
				What the event changed in the initial state, as the application folds it.
			{:else}
				What the event changed in the stream's state at version {count(version - 1n)}, as the application folds it.
			{/if}
		</p>
		{#if changes.length}
			<div class="overflow-x-auto rounded-md border">
				<Table.Root>
					<Table.Header class="bg-muted">
						<Table.Row>
							<Table.Head class="ps-4">Field</Table.Head>
							<Table.Head>Before</Table.Head>
							<Table.Head class="pe-4">After</Table.Head>
						</Table.Row>
					</Table.Header>
					<Table.Body>
						{#each changes as c, n (n)}
							<Table.Row>
								<Table.Cell class="ps-4 align-top font-mono">{c.path || 'The state'}</Table.Cell>
								{#each [c.before, c.after] as v, i (i)}
									<Table.Cell
										class="max-w-[24rem] align-top font-mono break-all whitespace-normal {i
											? 'bg-success/10 pe-4'
											: 'bg-destructive/5'}"
									>
										{#if v === undefined}<span class="text-muted-foreground">absent</span>{:else}{v}{/if}
									</Table.Cell>
								{/each}
							</Table.Row>
						{/each}
					</Table.Body>
				</Table.Root>
			</div>
		{:else}
			<p class="bg-muted text-muted-foreground rounded-md px-4 py-3">The event did not change the state.</p>
		{/if}
		<div>
			<Button variant="ghost" size="sm" onclick={() => (whole = !whole)}>
				{whole ? 'Hide' : 'Show'} the state at version {count(version)}
			</Button>
		</div>
		{#if whole}
			<JsonView json={folded} />
		{/if}
	{/if}
	{#if error}
		<Failure {error} title="Reading the state failed" />
	{/if}
</div>
