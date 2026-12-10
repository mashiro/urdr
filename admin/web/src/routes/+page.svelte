<script lang="ts">
	import ActivityIcon from '@lucide/svelte/icons/activity';
	import CalendarClockIcon from '@lucide/svelte/icons/calendar-clock';
	import DatabaseIcon from '@lucide/svelte/icons/database';
	import LayersIcon from '@lucide/svelte/icons/layers';
	import LoaderCircleIcon from '@lucide/svelte/icons/loader-circle';
	import SkipForwardIcon from '@lucide/svelte/icons/skip-forward';
	import ZapIcon from '@lucide/svelte/icons/zap';
	import { untrack } from 'svelte';
	import ActivityChart from '#lib/components/console/activity-chart.svelte';
	import Attention from '#lib/components/console/attention.svelte';
	import Empty from '#lib/components/console/empty.svelte';
	import Failure from '#lib/components/console/failure.svelte';
	import PageHeader from '#lib/components/console/page-header.svelte';
	import ProgressTable from '#lib/components/console/progress-table.svelte';
	import RequestState from '#lib/components/console/request-state.svelte';
	import Stat from '#lib/components/console/stat.svelte';
	import Term from '#lib/components/console/term.svelte';
	import TopEvents from '#lib/components/console/top-events.svelte';
	import WindowPicker from '#lib/components/console/window-picker.svelte';
	import { Badge } from '#lib/components/ui/badge/index.js';
	import * as Card from '#lib/components/ui/card/index.js';
	import { Skeleton } from '#lib/components/ui/skeleton/index.js';
	import * as Tabs from '#lib/components/ui/tabs/index.js';
	import { activity, windows } from '#lib/activity.svelte.js';
	import { ago, count } from '#lib/api.js';
	import { links } from '#lib/links.js';
	import { byHealth, live, reactorOf, readable } from '#lib/live.svelte.js';
	import { streamColor } from '#lib/look.js';
	import { cn } from '#lib/utils.js';
	import { RequestKind } from '#gen/urdr/v1/admin_pb.js';

	$effect(() => untrack(() => activity.start()));

	const status = $derived(live.status);
	const projections = $derived([...(status?.projections ?? [])].sort(byHealth));
	const reactors = $derived([...(status?.reactors ?? [])].sort(byHealth));
	const all = $derived([...projections, ...reactors]);
	const running = $derived(all.filter((p) => !p.stopped && !p.error && !p.paused).length);
	const stopped = $derived(all.some((p) => p.stopped));
	const skipping = $derived(all.filter((p) => p.skipped > 0));
	const skipped = $derived(skipping.reduce((n, p) => n + p.skipped, 0));
	const types = $derived((live.app?.streamTypes ?? []).map((t) => t.name));
	const kinds: Record<RequestKind, string> = {
		[RequestKind.UNSPECIFIED]: 'Request',
		[RequestKind.REBUILD]: 'Rebuild',
		[RequestKind.RETRY]: 'Retry',
		[RequestKind.RESUME]: 'Resume',
		[RequestKind.SKIP_FAILED]: 'Skip',
		[RequestKind.PAUSE]: 'Pause',
		[RequestKind.UNSCHEDULE]: 'Unschedule'
	};
	let tab = $state('projections');
</script>

<PageHeader title="Overview" lead="How the application is doing: what needs you, what it stores, and how far its background work is." />

{#if !status}
	<Skeleton class="h-20 rounded-xl" />
	<div class="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-4">
		{#each [0, 1, 2, 3] as i (i)}<Skeleton class="h-28 rounded-xl" />{/each}
	</div>
{:else}
	<Attention {status} />

	<section aria-label="Summary" class="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-4">
		<Stat
			label="Events stored"
			icon={DatabaseIcon}
			note={activity.value ? `${count(activity.total)} in the ${windows[activity.window].label.toLowerCase()}` : 'across all shards'}
		>
			{#snippet help()}<Term term="totalEvents">Total events</Term>{/snippet}
			{#if !activity.value}–{:else if live.app?.streamTypes.some((t) => t.readable)}<a class="link" href={links.live()}>{count(activity.value.totalEvents)}</a>{:else}{count(activity.value.totalEvents)}{/if}
		</Stat>
		<Stat
			label="Background work running"
			icon={LayersIcon}
			tone={stopped ? 'bad' : running < all.length ? 'warn' : 'ok'}
			note={all.length ? `of ${all.length} projections and reactors` : 'none runs'}
		>
			{count(running)}<span class="text-muted-foreground text-lg font-normal"> / {count(all.length)}</span>
		</Stat>
		<Stat
			label="Skipped events"
			icon={SkipForwardIcon}
			tone={skipped ? 'warn' : 'default'}
			note={skipping.length ? `in ${[...new Set(skipping.map(reactorOf))].join(', ')}` : 'none given up on'}
		>
			{#snippet help()}<Term term="skipped">Skipped events</Term>{/snippet}
			{#if skipped}<a class="link" href={links.skipped()}>{count(skipped)}</a>{:else}0{/if}
		</Stat>
		<Stat
			label="Overdue scheduled commands"
			icon={CalendarClockIcon}
			tone={status.overdue ? 'warn' : 'default'}
			note="due and not yet run"
		>
			{#snippet help()}<Term term="scheduled">Overdue scheduled commands</Term>{/snippet}
			{#if status.overdue}<a class="link" href={links.scheduled()}>{count(status.overdue)}</a>{:else}0{/if}
		</Stat>
	</section>

	<div class="grid grid-cols-1 gap-4 xl:grid-cols-3">
		<Card.Root class="xl:col-span-2">
			<Card.Header>
				<Card.Title class="flex items-center gap-2"><ActivityIcon class="size-4" />Events stored</Card.Title>
				<Card.Description>
					By stream type, {activity.value?.bucket && Number(activity.value.bucket.seconds) >= 120
						? `every ${Number(activity.value.bucket.seconds) / 60} minutes`
						: 'every minute'}.
					{#if activity.value?.partial}Only the latest 100,000 events are counted, so the earlier bars miss some.{/if}
				</Card.Description>
				<Card.Action><WindowPicker /></Card.Action>
			</Card.Header>
			<Card.Content class="flex flex-col gap-3">
				{#if activity.error}
					<Failure error={activity.error} title="Reading the activity failed" />
				{:else if !activity.value}
					<Skeleton class="h-56" />
				{:else}
					<ActivityChart {types} />
					<div class="flex flex-wrap gap-x-4 gap-y-1 text-sm">
						{#each types as t (t)}
							<a class="flex items-center gap-1.5" href={readable(t) ? links.streamList(t) : undefined}>
								<span class="size-2.5 rounded-sm" style="background: {streamColor(types, t)}"></span>
								<span class="font-mono">{t}</span>
								<span class="text-muted-foreground tabular-nums">{count(activity.byStreamType.get(t) ?? 0)}</span>
							</a>
						{/each}
					</div>
				{/if}
			</Card.Content>
		</Card.Root>
		<Card.Root>
			<Card.Header>
				<Card.Title>Busiest events</Card.Title>
				<Card.Description>The events stored most in the {windows[activity.window].label.toLowerCase()}.</Card.Description>
			</Card.Header>
			<Card.Content>
				{#if activity.value}<TopEvents {types} />{:else}<Skeleton class="h-56" />{/if}
			</Card.Content>
		</Card.Root>
	</div>

	{#if live.active.length}
		<Card.Root>
			<Card.Header>
				<Card.Title class="flex items-center gap-2"><LoaderCircleIcon class="text-info size-4 animate-spin" />Requests under way</Card.Title>
				<Card.Description><Term term="request">Work asked of the processes</Term> that has not finished.</Card.Description>
				<Card.Action><a class="link text-sm" href={links.requests()}>Every request</a></Card.Action>
			</Card.Header>
			<Card.Content>
				<ul class="flex flex-col gap-2">
					{#each live.active as r (r.id)}
						<li class="flex flex-wrap items-center gap-2 text-sm">
							<RequestState state={r.state} />
							<Badge variant="secondary">{kinds[r.kind]}</Badge>
							<span class="font-mono">{r.name}</span>
							<span class="text-muted-foreground">by {r.actor || 'someone'} · {ago(r.requestedAt, live.now)}</span>
						</li>
					{/each}
				</ul>
			</Card.Content>
		</Card.Root>
	{/if}

	<Tabs.Root bind:value={tab} class="gap-3">
		<div class="flex flex-wrap items-center justify-between gap-2">
			<Tabs.List>
				<Tabs.Trigger value="projections">
					<LayersIcon />Background projections
					<Badge variant="secondary" class="ms-1 h-5 px-1.5 tabular-nums">{projections.length}</Badge>
					{#if projections.some((p) => p.stopped || p.error)}
						<span class={cn('size-2 rounded-full', projections.some((p) => p.stopped) ? 'bg-destructive' : 'bg-warning')}></span>
					{/if}
				</Tabs.Trigger>
				<Tabs.Trigger value="reactors">
					<ZapIcon />Reactors
					<Badge variant="secondary" class="ms-1 h-5 px-1.5 tabular-nums">{reactors.length}</Badge>
					{#if reactors.some((p) => p.error)}<span class="bg-warning size-2 rounded-full"></span>{/if}
				</Tabs.Trigger>
			</Tabs.List>
			<span class="text-muted-foreground text-sm">Stopped and failing come first.</span>
		</div>
		<Tabs.Content value="projections">
			{#if projections.length}
				<ProgressTable rows={projections} href={(p) => links.projection(p.name)} />
			{:else}
				<Empty>The application runs no background projection.</Empty>
			{/if}
		</Tabs.Content>
		<Tabs.Content value="reactors">
			{#if reactors.length}
				<ProgressTable rows={reactors} href={(p) => links.reactor(reactorOf(p))} />
			{:else}
				<Empty>The application runs no reactor.</Empty>
			{/if}
		</Tabs.Content>
	</Tabs.Root>
{/if}
