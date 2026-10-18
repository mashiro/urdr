<script lang="ts">
	import Empty from '#lib/components/console/empty.svelte';
	import PageHeader from '#lib/components/console/page-header.svelte';
	import ProgressTable from '#lib/components/console/progress-table.svelte';
	import Section from '#lib/components/console/section.svelte';
	import Stat from '#lib/components/console/stat.svelte';
	import { Skeleton } from '#lib/components/ui/skeleton/index.js';
	import { count } from '#lib/api.js';
	import { links } from '#lib/links.js';
	import { byHealth, live, reactorOf } from '#lib/live.svelte.js';

	const status = $derived(live.status);
	const projections = $derived([...(status?.projections ?? [])].sort(byHealth));
	const reactors = $derived([...(status?.reactors ?? [])].sort(byHealth));
	const all = $derived([...projections, ...reactors]);
	const stopped = $derived(all.filter((p) => p.stopped));
	const failing = $derived(all.filter((p) => !p.stopped && p.error));
	const skipping = $derived(all.filter((p) => p.skipped > 0));
	const skipped = $derived(skipping.reduce((n, p) => n + p.skipped, 0));
	const names = (ps: { name: string }[]) => ps.map((p) => p.name).join(', ');
</script>

<PageHeader title="Overview" lead="Background projections and reactors. Stopped and failing come first." />

{#if !status}
	<div class="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-4">
		{#each [0, 1, 2, 3] as i (i)}<Skeleton class="h-28 rounded-xl" />{/each}
	</div>
{:else}
	<section aria-label="Summary" class="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-4">
		<Stat label="Stopped" note={names(stopped) || 'none'} bad={stopped.length > 0}>{count(stopped.length)}</Stat>
		<Stat label="Failing, retrying" note={names(failing) || 'none'}>{count(failing.length)}</Stat>
		<Stat
			label="Skipped events"
			note={skipping.length ? `in ${names(skipping.map((p) => ({ name: reactorOf(p) })))}` : 'none'}
		>
			{#if skipped}<a class="link" href={links.skipped()}>{count(skipped)}</a>{:else}0{/if}
		</Stat>
		<Stat label="Overdue scheduled commands" note="due and not yet run">
			{#if status.overdue}<a class="link" href={links.scheduled()}>{count(status.overdue)}</a>{:else}0{/if}
		</Stat>
	</section>

	<Section title="Background projections">
		{#if projections.length}
			<ProgressTable rows={projections} href={(p) => links.projection(p.name)} />
		{:else}
			<Empty>The application runs no background projection.</Empty>
		{/if}
	</Section>

	<Section title="Reactors">
		{#if reactors.length}
			<ProgressTable rows={reactors} href={(p) => links.reactor(reactorOf(p))} />
		{:else}
			<Empty>The application runs no reactor.</Empty>
		{/if}
	</Section>
{/if}
