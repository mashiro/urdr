<script lang="ts">
	import RefreshCwIcon from '@lucide/svelte/icons/refresh-cw';
	import SkipForwardIcon from '@lucide/svelte/icons/skip-forward';
	import { page } from '$app/state';
	import Confirm from '#lib/components/console/confirm.svelte';
	import Empty from '#lib/components/console/empty.svelte';
	import Failure from '#lib/components/console/failure.svelte';
	import ProgressTable from '#lib/components/console/progress-table.svelte';
	import Section from '#lib/components/console/section.svelte';
	import * as Alert from '#lib/components/ui/alert/index.js';
	import { Badge } from '#lib/components/ui/badge/index.js';
	import { Skeleton } from '#lib/components/ui/skeleton/index.js';
	import { admin, ago, clock, count } from '#lib/api.js';
	import { links } from '#lib/links.js';
	import { byHealth, live, partitions } from '#lib/live.svelte.js';
	import { Action } from '#lib/query.svelte.js';

	const name = $derived(page.params.name ?? '');
	const reactor = $derived(live.app?.reactors.find((r) => r.name === name));
	const ps = $derived(partitions(live.status?.reactors, name).sort(byHealth));
	const skipped = $derived(ps.reduce((n, p) => n + p.skipped, 0));

	// SvelteKit keeps the page for another reactor, so the action is new for
	// each: a skip of the last one's partition does not show for this one.
	const skip = $derived.by(() => {
		void name;
		return new Action();
	});
	// The partition and event the operator was shown when they chose to
	// skip it, so that one it fails on since is not skipped unseen.
	let skipping = $state<{ partition: string; position: bigint }>();

	async function onSkip() {
		const target = skipping;
		if (!target) return;
		if ((await skip.run(() => admin.skipFailedEvent({ name: target.partition, position: target.position }))) !== undefined)
			await live.refresh();
	}
</script>

{#if !live.app}
	<Skeleton class="h-10 w-64" />
{:else if !reactor}
	<Empty>
		No reactor is named <span class="font-mono">{name}</span>.
		<a class="link" href={links.reactors()}>See the reactors</a>.
	</Empty>
{:else}
	<div class="flex flex-wrap items-center gap-2">
		<h1 class="me-1 font-mono text-2xl font-semibold">{reactor.name}</h1>
		<Badge variant="secondary">{reactor.partitions} {reactor.partitions === 1 ? 'partition' : 'partitions'}</Badge>
		{#if skipped}
			<a href={links.skipped(name)}><Badge variant="outline">{count(skipped)} skipped</Badge></a>
		{/if}
	</div>

	{#each ps.filter((p) => p.error) as p (p.name)}
		<Alert.Root>
			<RefreshCwIcon class="text-warning" />
			<Alert.Title>
				<span class="font-mono">{p.name}</span> is retrying
				{#if p.failing}the event at position
					<a class="link" href={links.event(p.failing)}>{count(p.failing)}</a>{/if}
			</Alert.Title>
			<Alert.Description>
				<p>
					Since {clock(p.since)} ({ago(p.since, live.now)}). A reactor retries the event until its handler succeeds,
					its handler gives up with urdr.Skip, or you skip the event.
				</p>
				<pre
					class="bg-muted text-foreground w-full overflow-x-auto rounded-md px-4 py-3 font-mono text-[13px] whitespace-pre-wrap">{p.error}</pre>
				{#if p.failing}
					<div class="flex flex-wrap items-center gap-2">
						<Confirm
							action="Skip"
							variant="destructive"
							disabled={skip.busy || skip.denied}
							onopen={() => (skipping = { partition: p.name, position: p.failing })}
							onconfirm={onSkip}
						>
							{#snippet trigger()}<SkipForwardIcon />Skip this event{/snippet}
							{#snippet title()}Skip the event at position {count(p.failing)}?{/snippet}
							<span class="font-mono">{p.name}</span> records it as skipped and goes on with the next event, without
							storing what the failed reaction scheduled; the commands it sent stay sent. You can retry it later from
							Skipped events. If it fails on another event since, nothing is skipped.
						</Confirm>
					</div>
				{/if}
			</Alert.Description>
		</Alert.Root>
	{/each}
	{#if skip.error}<Failure error={skip.error} title="Skip failed" />{/if}

	<Section title="Partitions">
		{#if ps.length}
			<ProgressTable rows={ps} />
		{:else}
			<Empty>No process has recorded how far it is yet.</Empty>
		{/if}
	</Section>
{/if}
