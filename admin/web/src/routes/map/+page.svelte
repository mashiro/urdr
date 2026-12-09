<script lang="ts">
	import ArrowRightIcon from '@lucide/svelte/icons/arrow-right';
	import LayersIcon from '@lucide/svelte/icons/layers';
	import SendIcon from '@lucide/svelte/icons/send';
	import ZapIcon from '@lucide/svelte/icons/zap';
	import { untrack } from 'svelte';
	import CaseBadge from '#lib/components/console/case-badge.svelte';
	import Empty from '#lib/components/console/empty.svelte';
	import PageHeader from '#lib/components/console/page-header.svelte';
	import ProgressState from '#lib/components/console/progress-state.svelte';
	import Sparkline from '#lib/components/console/sparkline.svelte';
	import Term from '#lib/components/console/term.svelte';
	import WindowPicker from '#lib/components/console/window-picker.svelte';
	import { Badge } from '#lib/components/ui/badge/index.js';
	import * as Card from '#lib/components/ui/card/index.js';
	import { Skeleton } from '#lib/components/ui/skeleton/index.js';
	import * as Tooltip from '#lib/components/ui/tooltip/index.js';
	import { activity, windows } from '#lib/activity.svelte.js';
	import { count } from '#lib/api.js';
	import { links } from '#lib/links.js';
	import { byHealth, live, partitions } from '#lib/live.svelte.js';
	import { streamColor } from '#lib/look.js';
	import type { Progress } from '#gen/urdr/v1/admin_pb.js';

	$effect(() => untrack(() => activity.start()));

	const app = $derived(live.app);
	const types = $derived((app?.streamTypes ?? []).map((t) => t.name));
	const short = (name: string) => name.slice(name.lastIndexOf('.') + 1);
	const commandsOf = (t: string) => (app?.commands ?? []).filter((c) => c.streamTypes.includes(t));
	const projectionsOf = (t: string) => (app?.projections ?? []).filter((p) => p.streamTypes.includes(t));
	const reactorsOf = (t: string) => (app?.reactors ?? []).filter((r) => r.streamTypes.includes(t));
	const unlinked = $derived([
		...(app?.projections ?? []).filter((p) => !p.streamTypes.length).map((p) => ({ name: p.name, href: links.projection(p.name), kind: 'projection' })),
		...(app?.reactors ?? []).filter((r) => !r.streamTypes.length).map((r) => ({ name: r.name, href: links.reactor(r.name), kind: 'reactor' }))
	]);
	const projectionProgress = (name: string) => live.status?.projections.find((p) => p.name === name);
	// worst is a reactor's progress (or worst entry if multiple).
	const worst = (name: string): Progress | undefined => partitions(live.status?.reactors, name).sort(byHealth)[0];
	const series = (t: string) => activity.buckets.map((b) => b.by[t] ?? 0);
</script>

<PageHeader
	title="Application map"
	lead="How the application's parts connect: the commands that append events to each stream type, and the projections and reactors that read them."
>
	<WindowPicker />
</PageHeader>

{#if !app}
	<Skeleton class="h-64 rounded-xl" />
{:else if !types.length}
	<Empty>The application registered no stream type.</Empty>
{:else}
	<section aria-label="Parts" class="grid grid-cols-2 gap-3 md:grid-cols-4">
		{#each [{ n: app.commands.length, label: 'Commands', term: 'command' }, { n: types.length, label: 'Stream types', term: 'streamType' }, { n: app.projections.length, label: 'Projections', term: 'projection' }, { n: app.reactors.length, label: 'Reactors', term: 'reactor' }] as const as s (s.label)}
			<div class="bg-card rounded-xl border px-4 py-3">
				<div class="text-2xl font-semibold tabular-nums">{s.n}</div>
				<div class="text-muted-foreground text-sm"><Term term={s.term}>{s.label}</Term></div>
			</div>
		{/each}
	</section>

	<div class="text-muted-foreground hidden grid-cols-[minmax(0,0.9fr)_1rem_minmax(0,1.2fr)_1rem_minmax(0,1.4fr)] items-center gap-3 px-1 text-xs font-medium tracking-wide uppercase lg:grid">
		<span>Commands append</span><span></span><span>events to a stream type</span><span></span><span>which are read by</span>
	</div>

	{#each app.streamTypes as t (t.name)}
		{@const commands = commandsOf(t.name)}
		{@const projections = projectionsOf(t.name)}
		{@const reactors = reactorsOf(t.name)}
		{@const color = streamColor(types, t.name)}
		<section aria-label="Stream type {t.name}" class="grid grid-cols-1 items-stretch gap-3 lg:grid-cols-[minmax(0,0.9fr)_1rem_minmax(0,1.2fr)_1rem_minmax(0,1.4fr)]">
			<Card.Root class="gap-2 py-4">
				<Card.Header class="px-4">
					<Card.Description class="flex items-center gap-1.5"><SendIcon class="size-3.5" />Commands</Card.Description>
				</Card.Header>
				<Card.Content class="flex flex-col gap-1.5 px-4">
					{#each commands as c (c.name)}
						<Tooltip.Root>
							<Tooltip.Trigger class="w-fit">
								{#snippet child({ props })}
									<span {...props} class="bg-muted w-fit rounded-md px-2 py-1 font-mono text-xs">
										{short(c.name)}
										{#if c.streamTypes.length > 1}<span class="text-muted-foreground">+{c.streamTypes.length - 1}</span>{/if}
									</span>
								{/snippet}
							</Tooltip.Trigger>
							<Tooltip.Content>
								<span class="font-mono">{c.name}</span>
								{#if c.streamTypes.length > 1}<br />acts on {c.streamTypes.join(' and ')}{/if}
							</Tooltip.Content>
						</Tooltip.Root>
					{:else}
						<p class="text-muted-foreground text-sm">No command acts on it.</p>
					{/each}
				</Card.Content>
			</Card.Root>

			<div class="text-muted-foreground hidden items-center lg:flex"><ArrowRightIcon class="size-4" /></div>

			<Card.Root class="gap-3 border-2 py-4" style="border-color: color-mix(in oklch, {color} 45%, transparent)">
				<Card.Header class="px-4">
					<Card.Title class="flex items-center gap-2">
						<span class="size-3 rounded-sm" style="background: {color}"></span>
						{#if t.readable}
							<a class="link font-mono text-lg" href={links.streamList(t.name)}>{t.name}</a>
						{:else}
							<span class="font-mono text-lg">{t.name}</span>
						{/if}
					</Card.Title>
					<Card.Description class="font-mono text-xs">{t.union}</Card.Description>
					<Card.Action class="flex flex-col items-end gap-1">
						<Sparkline values={series(t.name)} {color} label="Events of {t.name} over the {windows[activity.window].label.toLowerCase()}" />
						<span class="text-muted-foreground text-xs tabular-nums">
							{count(activity.byStreamType.get(t.name) ?? 0)} events · {windows[activity.window].label.toLowerCase()}
						</span>
					</Card.Action>
				</Card.Header>
				<Card.Content class="flex flex-wrap gap-1.5 px-4">
					{#each t.cases as c (c)}<CaseBadge name={c} streamType={t.name} />{/each}
				</Card.Content>
			</Card.Root>

			<div class="text-muted-foreground hidden items-center lg:flex"><ArrowRightIcon class="size-4" /></div>

			<Card.Root class="gap-2 py-4">
				<Card.Header class="px-4">
					<Card.Description>Read by</Card.Description>
				</Card.Header>
				<Card.Content class="flex flex-col gap-1.5 px-4">
					{#each projections as p (p.name)}
						{@const s = projectionProgress(p.name)}
						<a href={links.projection(p.name)} class="hover:bg-muted flex items-center gap-2 rounded-md px-1.5 py-1 text-sm">
							<LayersIcon class="text-muted-foreground size-4 shrink-0" />
							<span class="truncate font-mono">{p.name}</span>
							<span class="ms-auto flex shrink-0 items-center gap-1">
								<Badge variant="secondary">{p.background ? 'background' : 'inline'}</Badge>
								{#if s}<ProgressState progress={s} short />{/if}
							</span>
						</a>
					{/each}
					{#each reactors as r (r.name)}
						{@const s = worst(r.name)}
						<a href={links.reactor(r.name)} class="hover:bg-muted flex items-center gap-2 rounded-md px-1.5 py-1 text-sm">
							<ZapIcon class="text-muted-foreground size-4 shrink-0" />
							<span class="truncate font-mono">{r.name}</span>
							<span class="ms-auto flex shrink-0 items-center gap-1">
								<Badge variant="secondary">reactor</Badge>
								{#if s}<ProgressState progress={s} short />{/if}
							</span>
						</a>
					{/each}
					{#if !projections.length && !reactors.length}
						<p class="text-muted-foreground text-sm">Nothing reads its events but the commands.</p>
					{/if}
				</Card.Content>
			</Card.Root>
		</section>
	{/each}

	{#if unlinked.length}
		<Card.Root>
			<Card.Header>
				<Card.Title>Not on the map</Card.Title>
				<Card.Description>
					Projections and reactors recorded without the stream types they read: by an older urdr, or registered with no handler.
				</Card.Description>
			</Card.Header>
			<Card.Content class="flex flex-wrap gap-2">
				{#each unlinked as u (u.kind + u.name)}
					<a class="link font-mono text-sm" href={u.href}>{u.name}</a>
				{/each}
			</Card.Content>
		</Card.Root>
	{/if}
{/if}
