<script lang="ts">
	import Empty from '#lib/components/console/empty.svelte';
	import PageHeader from '#lib/components/console/page-header.svelte';
	import ProgressState from '#lib/components/console/progress-state.svelte';
	import { Badge } from '#lib/components/ui/badge/index.js';
	import { Skeleton } from '#lib/components/ui/skeleton/index.js';
	import * as Table from '#lib/components/ui/table/index.js';
	import { ago, count, served } from '#lib/api.js';
	import { links } from '#lib/links.js';
	import { live } from '#lib/live.svelte.js';

	const projections = $derived(live.app?.projections ?? []);
	const progress = $derived(new Map((live.status?.projections ?? []).map((p) => [p.name, p])));
	const standalone = served.mode === 'standalone';
</script>

<PageHeader
	title="Projections"
	lead="The application's projections. An inline one is applied in the transaction of each command that appends its events; a background one follows the events after they are stored."
/>

{#if !live.app}
	<Skeleton class="h-40 rounded-lg" />
{:else if !projections.length}
	<Empty>The application registered no projection.</Empty>
{:else}
	<div class="overflow-hidden rounded-lg border">
		<Table.Root>
			<Table.Header class="bg-muted">
				<Table.Row>
					<Table.Head class="ps-4">Name</Table.Head>
					<Table.Head>Runs</Table.Head>
					<Table.Head>State</Table.Head>
					<Table.Head class="text-end">Position</Table.Head>
					<Table.Head class="text-end">Behind</Table.Head>
					<Table.Head class="text-end">Skipped</Table.Head>
					<Table.Head class={standalone ? '' : 'pe-4'}>Rebuild</Table.Head>
					{#if standalone}<Table.Head class="pe-4">Last seen</Table.Head>{/if}
				</Table.Row>
			</Table.Header>
			<Table.Body>
				{#each projections as p (p.name)}
					{@const s = progress.get(p.name)}
					<Table.Row>
						<Table.Cell class="ps-4 font-mono"><a class="link" href={links.projection(p.name)}>{p.name}</a></Table.Cell>
						<Table.Cell><Badge variant="secondary">{p.background ? 'Background' : 'Inline'}</Badge></Table.Cell>
						{#if s}
							<Table.Cell><ProgressState progress={s} /></Table.Cell>
							<Table.Cell class="text-end font-mono tabular-nums">{count(s.position)}</Table.Cell>
							<Table.Cell class="text-end font-mono tabular-nums">{count(s.behind)}</Table.Cell>
							<Table.Cell class="text-end font-mono tabular-nums">{count(s.skipped)}</Table.Cell>
						{:else if !p.background}
							<Table.Cell colspan={4} class="text-muted-foreground">
								Applied with each command, so never behind and never skipping
							</Table.Cell>
						{:else}
							<Table.Cell colspan={4} class="text-muted-foreground">No process has recorded how far it is yet</Table.Cell>
						{/if}
						<Table.Cell class={standalone ? '' : 'pe-4'}>
							{#if p.rebuildable}Can be rebuilt{:else}<span class="text-muted-foreground">Cannot: no WithReset</span>{/if}
						</Table.Cell>
						{#if standalone}<Table.Cell class="pe-4">{ago(p.lastSeenAt, live.now)}</Table.Cell>{/if}
					</Table.Row>
				{/each}
			</Table.Body>
		</Table.Root>
	</div>
	<p class="text-muted-foreground text-xs">
		Rebuilding a projection empties its tables and applies every event again, as when its code changed what it writes.
		Only a projection registered with WithReset, which says how to empty its tables, can be rebuilt; do it from its
		page.
	</p>
{/if}
