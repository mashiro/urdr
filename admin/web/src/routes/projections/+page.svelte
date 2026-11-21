<script lang="ts">
	import RotateCcwIcon from '@lucide/svelte/icons/rotate-ccw';
	import Empty from '#lib/components/console/empty.svelte';
	import PageHeader from '#lib/components/console/page-header.svelte';
	import ProgressState from '#lib/components/console/progress-state.svelte';
	import Term from '#lib/components/console/term.svelte';
	import { Badge } from '#lib/components/ui/badge/index.js';
	import { Progress as Bar } from '#lib/components/ui/progress/index.js';
	import { Skeleton } from '#lib/components/ui/skeleton/index.js';
	import * as Table from '#lib/components/ui/table/index.js';
	import * as Tabs from '#lib/components/ui/tabs/index.js';
	import * as Tooltip from '#lib/components/ui/tooltip/index.js';
	import { ago, count, lag, served } from '#lib/api.js';
	import { links } from '#lib/links.js';
	import { done, health, live } from '#lib/live.svelte.js';
	import { streamColor } from '#lib/look.js';
	import { cn } from '#lib/utils.js';

	const progress = $derived(new Map((live.status?.projections ?? []).map((p) => [p.name, p])));
	const rank = (name: string) => {
		const p = progress.get(name);
		return p ? health(p) : 4;
	};
	const projections = $derived(
		[...(live.app?.projections ?? [])].sort((a, b) => rank(a.name) - rank(b.name) || a.name.localeCompare(b.name))
	);
	const types = $derived((live.app?.streamTypes ?? []).map((t) => t.name));
	const standalone = served.mode === 'standalone';
	const attention = $derived(projections.filter((p) => progress.get(p.name)?.stopped || progress.get(p.name)?.error));

	let picked = $state('all');
	// Nothing left to attend to shows all again.
	const filter = $derived(picked === 'attention' && !attention.length ? 'all' : picked);
	const shown = $derived(
		filter === 'attention'
			? attention
			: filter === 'background'
				? projections.filter((p) => p.background)
				: filter === 'inline'
					? projections.filter((p) => !p.background)
					: projections
	);
</script>

<PageHeader
	title="Projections"
	lead="The read models the application builds from its events. Stopped and failing come first; hover a state to see its error."
/>

{#if !live.app}
	<Skeleton class="h-40 rounded-lg" />
{:else if !projections.length}
	<Empty>The application registered no projection.</Empty>
{:else}
	<Tabs.Root bind:value={() => filter, (v) => (picked = v)}>
		<Tabs.List>
			<Tabs.Trigger value="all">All <span class="text-muted-foreground tabular-nums">{projections.length}</span></Tabs.Trigger>
			<Tabs.Trigger value="attention" disabled={!attention.length}>
				Needs attention
				<span class={cn('tabular-nums', attention.length ? 'text-destructive font-semibold' : 'text-muted-foreground')}>{attention.length}</span>
			</Tabs.Trigger>
			<Tabs.Trigger value="background">
				Background <span class="text-muted-foreground tabular-nums">{projections.filter((p) => p.background).length}</span>
			</Tabs.Trigger>
			<Tabs.Trigger value="inline">
				Inline <span class="text-muted-foreground tabular-nums">{projections.filter((p) => !p.background).length}</span>
			</Tabs.Trigger>
		</Tabs.List>
	</Tabs.Root>

	<div class="overflow-hidden rounded-lg border">
		<Table.Root>
			<Table.Header class="bg-muted">
				<Table.Row>
					<Table.Head class="ps-4">Name</Table.Head>
					<Table.Head>Reads</Table.Head>
					<Table.Head><Term term="background">Runs</Term></Table.Head>
					<Table.Head>State</Table.Head>
					<Table.Head class="w-36">Progress</Table.Head>
					<Table.Head class="text-end"><Term term="behind">Behind</Term></Table.Head>
					<Table.Head class="text-end"><Term term="lag">Oldest unseen</Term></Table.Head>
					<Table.Head class="text-end"><Term term="skipped">Skipped</Term></Table.Head>
					<Table.Head class={standalone ? '' : 'pe-4'}>Rebuild</Table.Head>
					{#if standalone}<Table.Head class="pe-4">Last seen</Table.Head>{/if}
				</Table.Row>
			</Table.Header>
			<Table.Body>
				{#each shown as p (p.name)}
					{@const s = progress.get(p.name)}
					<Table.Row class={cn(s?.stopped && 'bg-destructive/5', !s?.stopped && s?.error && 'bg-warning/5')}>
						<Table.Cell class="ps-4 font-mono"><a class="link" href={links.projection(p.name)}>{p.name}</a></Table.Cell>
						<Table.Cell>
							<span class="flex flex-wrap gap-1">
								{#each p.streamTypes as t (t)}
									<span class="inline-flex items-center gap-1 font-mono text-xs">
										<span class="size-2 rounded-sm" style="background: {streamColor(types, t)}"></span>{t}
									</span>
								{:else}
									<span class="text-muted-foreground">–</span>
								{/each}
							</span>
						</Table.Cell>
						<Table.Cell><Badge variant="secondary">{p.background ? 'Background' : 'Inline'}</Badge></Table.Cell>
						{#if s}
							<Table.Cell><ProgressState progress={s} detail /></Table.Cell>
							<Table.Cell>
								<Bar
									value={done(s)}
									class={cn('h-1.5', s.stopped ? '*:bg-destructive' : s.error ? '*:bg-warning' : s.behind > 0n ? '*:bg-info' : '*:bg-success')}
									aria-label="{done(s).toFixed(1)}% of the events applied"
								/>
							</Table.Cell>
							<Table.Cell class={cn('text-end font-mono tabular-nums', s.behind > 0n && 'font-semibold')}>{count(s.behind)}</Table.Cell>
							<Table.Cell class="text-end tabular-nums">{s.behind > 0n ? lag(s.lag) : '–'}</Table.Cell>
							<Table.Cell class="text-end font-mono tabular-nums">
								{#if s.skipped}<a class="link" href={links.skipped(p.name)}>{count(s.skipped)}</a>{:else}0{/if}
							</Table.Cell>
						{:else if !p.background}
							<Table.Cell colspan={5} class="text-muted-foreground">
								Applied with each command, so never behind and never skipping
							</Table.Cell>
						{:else}
							<Table.Cell colspan={5} class="text-muted-foreground">No process has recorded how far it is yet</Table.Cell>
						{/if}
						<Table.Cell class={standalone ? '' : 'pe-4'}>
							{#if p.rebuildable}
								<span class="inline-flex items-center gap-1"><RotateCcwIcon class="text-muted-foreground size-3.5" />Can be rebuilt</span>
							{:else}
								<Tooltip.Root>
									<Tooltip.Trigger class="text-muted-foreground cursor-help">Cannot</Tooltip.Trigger>
									<Tooltip.Content>It was registered without WithSchema or WithReset, which say how to empty its tables.</Tooltip.Content>
								</Tooltip.Root>
							{/if}
						</Table.Cell>
						{#if standalone}<Table.Cell class="pe-4">{ago(p.lastSeenAt, live.now)}</Table.Cell>{/if}
					</Table.Row>
				{/each}
			</Table.Body>
		</Table.Root>
	</div>
	<p class="text-muted-foreground text-xs">
		Rebuilding a projection empties its tables and applies every event again, as when its code changed what it writes.
		Only a projection registered with WithSchema or WithReset, which say how to empty its tables, can be rebuilt; do it
		from its page.
	</p>
{/if}
