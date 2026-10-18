<!-- A stream's state at a version, as the application folds its events,
read when asked. Only the application's admin server can. -->
<script lang="ts">
	import BoxIcon from '@lucide/svelte/icons/box';
	import Failure from '#lib/components/console/failure.svelte';
	import { Button } from '#lib/components/ui/button/index.js';
	import { admin, count, pretty } from '#lib/api.js';

	let { streamType, streamId, version }: { streamType: string; streamId: string; version: bigint } = $props();

	let folded = $state<string>();
	let error = $state.raw<unknown>();
	let loading = $state(false);

	async function load() {
		loading = true;
		error = undefined;
		try {
			const res = await admin.getStreamState({ streamType, streamId, version });
			folded = res.json;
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
				<BoxIcon />{loading ? 'Reading the state' : `Show the state at version ${count(version)}`}
			</Button>
		</div>
	{:else}
		<p class="text-muted-foreground text-xs">
			The stream's state at version {count(version)}, as the application folds its events up to it.
		</p>
		<pre class="bg-muted overflow-x-auto rounded-md px-4 py-3 font-mono text-[13px] leading-5">{pretty(folded)}</pre>
	{/if}
	{#if error}
		<Failure {error} title="Reading the state failed" />
	{/if}
</div>
