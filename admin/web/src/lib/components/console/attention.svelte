<!-- What needs an operator, at the top of the overview: what is wrong with the
Cell, then the stopped and failing reactors, each with its error and a link to
it, or that everything runs. -->
<script lang="ts">
	import ArrowRightIcon from '@lucide/svelte/icons/arrow-right';
	import CircleAlertIcon from '@lucide/svelte/icons/circle-alert';
	import CircleCheckBigIcon from '@lucide/svelte/icons/circle-check-big';
	import RefreshCwIcon from '@lucide/svelte/icons/refresh-cw';
	import { Button } from '#lib/components/ui/button/index.js';
	import * as Item from '#lib/components/ui/item/index.js';
	import { ago, count } from '#lib/api.js';
	import { links } from '#lib/links.js';
	import { live, reactorOf, troubles } from '#lib/live.svelte.js';
	import { cn } from '#lib/utils.js';
	import type { GetStatusResponse, Progress } from '#gen/urdr/v1/admin_pb.js';

	let { status }: { status: GetStatusResponse } = $props();

	type Row = { p: Progress; kind: 'reactor' };
	const rows = $derived<Row[]>([
		...status.reactors.filter((p) => p.error).map((p) => ({ p, kind: 'reactor' as const }))
	].sort((a, b) => Number(b.p.stopped) - Number(a.p.stopped)));
	const cell = $derived(troubles(status));
	const stopped = $derived(rows.some((r) => r.p.stopped) || cell.some((t) => t.bad));
	const total = $derived(rows.length + cell.length);
	const all = $derived(status.reactors.length);
	const href = (r: Row) => links.reactor(reactorOf(r.p));
	const firstLine = (s: string) => s.split('\n')[0];
</script>

{#if total}
	<section
		aria-label="Needs attention"
		class={cn(
			'flex flex-col gap-3 rounded-xl border p-4',
			stopped ? 'border-destructive/40 bg-destructive/5' : 'border-warning/50 bg-warning/5'
		)}
	>
		<div class="flex items-center gap-3">
			<span
				class={cn(
					'grid size-9 shrink-0 place-items-center rounded-full',
					stopped ? 'bg-destructive text-white' : 'bg-warning text-black'
				)}
			>
				{#if stopped}<CircleAlertIcon class="size-5" />{:else}<RefreshCwIcon class="size-5" />{/if}
			</span>
			<div>
				<h2 class="font-semibold">
					{total === 1 ? '1 needs attention' : `${total} need attention`}
				</h2>
				{#if rows.length}
					<p class="text-muted-foreground text-sm">
						Reactors retry by themselves, waiting longer each time; skip the event if it can never succeed.
					</p>
				{/if}
			</div>
		</div>
		<Item.Group class="bg-background gap-0 overflow-hidden rounded-lg border">
			{#each cell as t, i (t.title)}
				{#if i}<Item.Separator class="my-0" />{/if}
				<Item.Root size="sm" class="rounded-none">
					<Item.Media><CircleAlertIcon class={cn('size-5', t.bad ? 'text-destructive' : 'text-warning')} /></Item.Media>
					<Item.Content class="min-w-0">
						<Item.Title>{t.title}</Item.Title>
						<Item.Description class="break-all">{t.text}</Item.Description>
					</Item.Content>
				</Item.Root>
			{/each}
			{#each rows as r, i (r.p.name)}
				{#if i || cell.length}<Item.Separator class="my-0" />{/if}
				<Item.Root size="sm" class="rounded-none">
					<Item.Media>
						{#if r.p.stopped}
							<CircleAlertIcon class="text-destructive size-5" />
						{:else}
							<RefreshCwIcon class="text-warning size-5" />
						{/if}
					</Item.Media>
					<Item.Content class="min-w-0">
						<Item.Title class="font-mono">
							{r.p.name}
							<span class="text-muted-foreground font-sans text-xs font-normal">
								reactor · {r.p.stopped ? 'stopped' : 'retrying'}
								{#if r.p.failing}on event <span class="font-mono">{r.p.failing}</span>{/if} · {ago(r.p.since, live.now)} · {count(r.p.behind)} behind
							</span>
						</Item.Title>
						<Item.Description class="font-mono text-xs break-all">{firstLine(r.p.error)}</Item.Description>
					</Item.Content>
					<Item.Actions>
						<Button variant="outline" size="sm" href={href(r)}>Open<ArrowRightIcon /></Button>
					</Item.Actions>
				</Item.Root>
			{/each}
		</Item.Group>
	</section>
{:else if status}
	<section
		aria-label="Health"
		class="border-success/40 bg-success/5 flex items-center gap-3 rounded-xl border p-4"
	>
		<span class="bg-success grid size-9 shrink-0 place-items-center rounded-full text-white">
			<CircleCheckBigIcon class="size-5" />
		</span>
		<div>
			<h2 class="font-semibold">Everything runs</h2>
			<p class="text-muted-foreground text-sm">
				{#if all}
					{status.reactors.length}
					{status.reactors.length === 1 ? 'reactor' : 'reactors'} follow the events.
				{:else}
					The application runs no reactor.
				{/if}
			</p>
		</div>
	</section>
{/if}
