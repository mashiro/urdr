<!-- Reactor progress. -->
<script lang="ts">
	import { Progress as Bar } from '#lib/components/ui/progress/index.js';
	import * as Table from '#lib/components/ui/table/index.js';
	import { count, lag } from '#lib/api.js';
	import { done } from '#lib/live.svelte.js';
	import { cn } from '#lib/utils.js';
	import type { Progress } from '#gen/urdr/v1/admin_pb.js';
	import ProgressState from './progress-state.svelte';
	import Term from './term.svelte';

	let { rows, href }: { rows: Progress[]; href?: (p: Progress) => string } = $props();
</script>

<div class="overflow-hidden rounded-lg border">
	<Table.Root>
		<Table.Header class="bg-muted">
			<Table.Row>
				<Table.Head class="ps-4">Name</Table.Head>
				<Table.Head>State</Table.Head>
				<Table.Head class="w-40">Progress</Table.Head>
				<Table.Head class="text-end"><Term term="totalEvents">Total events</Term></Table.Head>
				<Table.Head class="text-end"><Term term="behind">Behind</Term></Table.Head>
				<Table.Head class="text-end"><Term term="lag">Oldest unseen</Term></Table.Head>
				<Table.Head class="text-end"><Term term="parked">Parked</Term></Table.Head>
				<Table.Head class="pe-4 text-end"><Term term="skipped">Skipped</Term></Table.Head>
			</Table.Row>
		</Table.Header>
		<Table.Body>
			{#each rows as p (p.name)}
				<Table.Row class={cn(p.stopped && 'bg-destructive/5', !p.stopped && p.error && 'bg-warning/5')}>
					<Table.Cell class="ps-4 font-mono">
						{#if href}<a class="link" href={href(p)}>{p.name}</a>{:else}{p.name}{/if}
					</Table.Cell>
					<Table.Cell><ProgressState progress={p} detail /></Table.Cell>
					<Table.Cell>
						<Bar
							value={done(p)}
							class={cn('h-1.5', p.stopped ? '*:bg-destructive' : p.error ? '*:bg-warning' : p.behind > 0n ? '*:bg-info' : '*:bg-success')}
							aria-label="{p.name}: {done(p).toFixed(1)}% of the events passed"
						/>
					</Table.Cell>
					<Table.Cell class="text-end font-mono tabular-nums">{count(p.totalEvents)}</Table.Cell>
					<Table.Cell class={cn('text-end font-mono tabular-nums', p.behind > 0n && 'font-semibold')}>{count(p.behind)}</Table.Cell>
					<Table.Cell class="text-end tabular-nums">
						{#if p.behind > 0n}{lag(p.lag)}{:else}<span class="text-muted-foreground">–</span>{/if}
					</Table.Cell>
					<Table.Cell class={cn('text-end font-mono tabular-nums', p.parked > 0 && 'font-semibold')}>{count(p.parked)}</Table.Cell>
					<Table.Cell class="pe-4 text-end font-mono tabular-nums">{count(p.skipped)}</Table.Cell>
				</Table.Row>
			{/each}
		</Table.Body>
	</Table.Root>
</div>
