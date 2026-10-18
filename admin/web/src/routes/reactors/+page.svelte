<script lang="ts">
	import Empty from '#lib/components/console/empty.svelte';
	import PageHeader from '#lib/components/console/page-header.svelte';
	import ProgressState from '#lib/components/console/progress-state.svelte';
	import { Skeleton } from '#lib/components/ui/skeleton/index.js';
	import * as Table from '#lib/components/ui/table/index.js';
	import { ago, count, lag, served } from '#lib/api.js';
	import { links } from '#lib/links.js';
	import { byHealth, live, partitions } from '#lib/live.svelte.js';

	const reactors = $derived(live.app?.reactors ?? []);
	const standalone = served.mode === 'standalone';
</script>

<PageHeader title="Reactors" lead="The application's reactors. The worst of a reactor's partitions sets its state." />

{#if !live.app}
	<Skeleton class="h-40 rounded-lg" />
{:else if !reactors.length}
	<Empty>The application registered no reactor.</Empty>
{:else}
	<div class="overflow-hidden rounded-lg border">
		<Table.Root>
			<Table.Header class="bg-muted">
				<Table.Row>
					<Table.Head class="ps-4">Name</Table.Head>
					<Table.Head class="text-end">Partitions</Table.Head>
					<Table.Head>State</Table.Head>
					<Table.Head class="text-end">Behind</Table.Head>
					<Table.Head class="text-end">Oldest unseen</Table.Head>
					<Table.Head class={standalone ? 'text-end' : 'pe-4 text-end'}>Skipped</Table.Head>
					{#if standalone}<Table.Head class="pe-4">Last seen</Table.Head>{/if}
				</Table.Row>
			</Table.Header>
			<Table.Body>
				{#each reactors as r (r.name)}
					{@const ps = partitions(live.status?.reactors, r.name).sort(byHealth)}
					{@const behind = ps.reduce((n, p) => n + p.behind, 0n)}
					{@const oldest = ps.filter((p) => p.behind > 0n).sort((a, b) => Number((b.lag?.seconds ?? 0n) - (a.lag?.seconds ?? 0n)))[0]}
					<Table.Row>
						<Table.Cell class="ps-4 font-mono"><a class="link" href={links.reactor(r.name)}>{r.name}</a></Table.Cell>
						<Table.Cell class="text-end font-mono tabular-nums">{r.partitions}</Table.Cell>
						<Table.Cell>
							{#if ps[0]}<ProgressState progress={ps[0]} short />{:else}<span class="text-muted-foreground">–</span>{/if}
						</Table.Cell>
						<Table.Cell class="text-end font-mono tabular-nums">{ps.length ? count(behind) : '–'}</Table.Cell>
						<Table.Cell class="text-end tabular-nums">{oldest ? lag(oldest.lag) : '–'}</Table.Cell>
						<Table.Cell class={standalone ? 'text-end font-mono tabular-nums' : 'pe-4 text-end font-mono tabular-nums'}>
							{ps.length ? count(ps.reduce((n, p) => n + p.skipped, 0)) : '–'}
						</Table.Cell>
						{#if standalone}<Table.Cell class="pe-4">{ago(r.lastSeenAt, live.now)}</Table.Cell>{/if}
					</Table.Row>
				{/each}
			</Table.Body>
		</Table.Root>
	</div>
{/if}
