<!-- How far background projections or reactor partitions are, as a table. -->
<script lang="ts">
	import * as Table from '#lib/components/ui/table/index.js';
	import { count, lag } from '#lib/api.js';
	import type { Progress } from '#gen/urdr/v1/admin_pb.js';
	import ProgressState from './progress-state.svelte';

	let { rows, href }: { rows: Progress[]; href?: (p: Progress) => string } = $props();
</script>

<div class="overflow-hidden rounded-lg border">
	<Table.Root>
		<Table.Header class="bg-muted">
			<Table.Row>
				<Table.Head class="ps-4">Name</Table.Head>
				<Table.Head>State</Table.Head>
				<Table.Head class="text-end">Position</Table.Head>
				<Table.Head class="text-end">Behind</Table.Head>
				<Table.Head class="text-end">Oldest unseen</Table.Head>
				<Table.Head class="pe-4 text-end">Skipped</Table.Head>
			</Table.Row>
		</Table.Header>
		<Table.Body>
			{#each rows as p (p.name)}
				<Table.Row>
					<Table.Cell class="ps-4 font-mono">
						{#if href}<a class="link" href={href(p)}>{p.name}</a>{:else}{p.name}{/if}
					</Table.Cell>
					<Table.Cell><ProgressState progress={p} /></Table.Cell>
					<Table.Cell class="text-end font-mono tabular-nums">{count(p.position)}</Table.Cell>
					<Table.Cell class="text-end font-mono tabular-nums">{count(p.behind)}</Table.Cell>
					<Table.Cell class="text-end tabular-nums">
						{#if p.behind > 0n}{lag(p.lag)}{:else}<span class="text-muted-foreground">–</span>{/if}
					</Table.Cell>
					<Table.Cell class="pe-4 text-end font-mono tabular-nums">{count(p.skipped)}</Table.Cell>
				</Table.Row>
			{/each}
		</Table.Body>
	</Table.Root>
</div>
