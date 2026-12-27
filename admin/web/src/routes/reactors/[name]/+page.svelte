<script lang="ts">
	import PauseIcon from '@lucide/svelte/icons/pause';
	import PlayIcon from '@lucide/svelte/icons/play';
	import RefreshCwIcon from '@lucide/svelte/icons/refresh-cw';
	import SnowflakeIcon from '@lucide/svelte/icons/snowflake';
	import SkipForwardIcon from '@lucide/svelte/icons/skip-forward';
	import { page } from '$app/state';
	import { toast } from 'svelte-sonner';
	import { streamColor } from '#lib/look.js';
	import ScheduledState from '#lib/components/console/scheduled-state.svelte';
	import Confirm from '#lib/components/console/confirm.svelte';
	import Empty from '#lib/components/console/empty.svelte';
	import Failure from '#lib/components/console/failure.svelte';
	import ProgressTable from '#lib/components/console/progress-table.svelte';
	import Outstanding from '#lib/components/console/outstanding.svelte';
	import Section from '#lib/components/console/section.svelte';
	import * as Alert from '#lib/components/ui/alert/index.js';
	import { Badge } from '#lib/components/ui/badge/index.js';
	import { Skeleton } from '#lib/components/ui/skeleton/index.js';
	import * as Table from '#lib/components/ui/table/index.js';
	import { admin, ago, clock, count } from '#lib/api.js';
	import { links } from '#lib/links.js';
	import { byHealth, live, partitions, readable } from '#lib/live.svelte.js';
	import { cn } from '#lib/utils.js';
	import { Action, Query } from '#lib/query.svelte.js';
	import type { ParkedStream, ScheduledCommand } from '#gen/urdr/v1/admin_pb.js';

	const name = $derived(page.params.name ?? '');
	const reactor = $derived(live.app?.reactors.find((r) => r.name === name));
	const ps = $derived(partitions(live.status?.reactors, name).sort(byHealth));
	// A reactor is paused as a whole.
	const paused = $derived(ps.some((p) => p.paused));
	const version = $derived(ps[0]?.handlerVersion ?? 0n);
	const waiting = $derived(ps.reduce((n, p) => (p.behind > n ? p.behind : n), 0n));
	const types = $derived((live.app?.streamTypes ?? []).map((t) => t.name));

	const parked = $derived(ps.reduce((n, p) => n + p.parked, 0));
	const streams = new Query<ParkedStream[]>();
	$effect(() => {
		void live.updated;
		const n = name;
		const any = parked > 0;
		void streams.run(async () => (any ? (await admin.listParkedStreams({ name: n })).streams : []), n);
	});

	// timersShown is how many of the commands its timers scheduled the page
	// shows, the soonest first.
	const timersShown = 10;
	const timers = new Query<ScheduledCommand[]>();
	$effect(() => {
		void live.updated;
		const n = name;
		void timers.run(async () => (await admin.listScheduledCommands({ reactor: n, limit: timersShown })).commands, n);
	});

	// SvelteKit keeps the page for another reactor, so the actions are new
	// for each: a skip of the last one does not show for this one.
	const actions = $derived.by(() => {
		void name;
		return { skip: new Action(), pause: new Action(), resume: new Action() };
	});
	const skip = $derived(actions.skip);
	const pause = $derived(actions.pause);
	const resume = $derived(actions.resume);
	// The reactor and event the operator was shown when they chose to
	// skip it, so that one it fails on since is not skipped unseen.
	let skipping = $state<{ name: string; position: string }>();

	async function onSkip() {
		const target = skipping;
		if (!target) return;
		if ((await skip.run(() => admin.skipFailedEvent({ name: target.name, position: target.position }))) !== undefined) {
			toast.success(`Skipped event ${target.position}`, {
				description: `${target.name} goes on after it.`
			});
			await live.refresh();
		}
	}
	async function onPause() {
		const n = name;
		if ((await pause.run(() => admin.pauseReactor({ name: n }))) !== undefined) {
			// A resume that failed before is no longer what happened last.
			resume.error = undefined;
			toast.success(`Paused ${n}`, { description: 'It begins no reaction until it is resumed.' });
			await live.refresh();
		}
	}
	async function onResume() {
		const n = name;
		if ((await resume.run(() => admin.resumeReactor({ name: n }))) !== undefined) {
			// A pause that failed before is no longer what happened last.
			pause.error = undefined;
			toast.success(`Resumed ${n}`, { description: 'It goes on from the event it was at.' });
			await live.refresh();
		}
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
		<Badge variant="secondary">{reactor.workers} {reactor.workers === 1 ? 'worker' : 'workers'}</Badge>
		{#if version}<Badge variant="outline">handler version {version}</Badge>{/if}
		{#if paused}<Badge variant="outline"><PauseIcon />Paused</Badge>{/if}
		{#if !paused && live.status}
			<div class="ms-auto">
				<Confirm action="Pause" disabled={pause.busy || pause.denied} onconfirm={onPause}>
					{#snippet trigger()}<PauseIcon />Pause{/snippet}
					{#snippet title()}Pause {name}?{/snippet}
					<span class="font-mono">{name}</span> begins no reaction, in any process, until you resume it: a reaction in
					progress finishes, and the events wait for it. The commands its timers already scheduled still run. A failure it is retrying is forgotten, and the event tried again once it is
					resumed.
				</Confirm>
			</div>
		{/if}
	</div>
	{#if reactor.streamTypes.length}
		<p class="text-muted-foreground -mt-3 flex flex-wrap items-center gap-2 text-sm">
			Reacts to the events of
			{#each reactor.streamTypes as t (t)}
				<a class={cn('inline-flex items-center gap-1 font-mono', readable(t) && 'link')} href={readable(t) ? links.streamList(t) : undefined}>
					<span class="size-2 rounded-sm" style="background: {streamColor(types, t)}"></span>{t}
				</a>
			{/each}
			· <a class="link" href={links.map()}>see the application map</a>
		</p>
	{/if}

	{#if paused}
		<Alert.Root>
			<PauseIcon />
			<Alert.Title><span class="font-mono">{name}</span> is paused</Alert.Title>
			<Alert.Description>
				<p>
					It begins no reaction, in any process, until it is resumed; {count(waiting)}
					{waiting === 1n ? 'event waits' : 'events wait'} for it. The commands its timers already scheduled still run.
				</p>
				<div class="flex flex-wrap items-center gap-2">
					<Confirm action="Resume" disabled={resume.busy || resume.denied} onconfirm={onResume}>
						{#snippet trigger()}<PlayIcon />Resume{/snippet}
						{#snippet title()}Resume {name}?{/snippet}
						<span class="font-mono">{name}</span> goes on from the event it was at, in every process running it, and
						reacts to the events that waited.
					</Confirm>
				</div>
			</Alert.Description>
		</Alert.Root>
	{/if}
	{#if ps.some((p) => p.frozen)}
		<Alert.Root>
			<SnowflakeIcon />
			<Alert.Title><span class="font-mono">{name}</span> is being handed over</Alert.Title>
			<Alert.Description>
				<p>
					It gets no new events until the operation ends. If the process that ran it is gone, complete or abort it with
					the same ID. <a class="link" href={links.requests(name)}>See its history</a>.
				</p>
			</Alert.Description>
		</Alert.Root>
	{/if}
	{#if pause.error}<Failure error={pause.error} title="Pause failed" />{/if}
	{#if resume.error}<Failure error={resume.error} title="Resume failed" />{/if}

	{#each ps.filter((p) => p.error) as p (p.name)}
		<Alert.Root class="border-warning/50 bg-warning/5">
			<RefreshCwIcon class="text-warning" />
			<Alert.Title>
				<span class="font-mono">{p.name}</span> is failing
				{#if p.failing}on event
					<a class="link font-mono" href={links.event(p.failing)}>{p.failing}</a>{/if}
			</Alert.Title>
			<Alert.Description>
				<p>
					Since {clock(p.since)} ({ago(p.since, live.now)}). The event holds back its stream until its handler
					succeeds or gives up with urdr.Skip, or you skip the event.
				</p>
				<pre
					class="bg-muted text-foreground w-full overflow-x-auto rounded-md px-4 py-3 font-mono text-[13px] whitespace-pre-wrap">{p.error}</pre>
				{#if p.failing}
					<div class="flex flex-wrap items-center gap-2">
						<Confirm
							action="Skip"
							variant="destructive"
							disabled={skip.busy || skip.denied}
							onopen={() => (skipping = { name: p.name, position: p.failing })}
							onconfirm={onSkip}
						>
							{#snippet trigger()}<SkipForwardIcon />Skip this event{/snippet}
							{#snippet title()}Skip event <span class="font-mono">{p.failing}</span>?{/snippet}
							<span class="font-mono">{p.name}</span> records it as skipped and goes on with the next event, without
							storing what the failed reaction scheduled; the commands it sent stay sent. It never handles the event again. If it fails on another event since, nothing is skipped.
						</Confirm>
					</div>
				{/if}
			</Alert.Description>
		</Alert.Root>
	{/each}
	{#if skip.error}<Failure error={skip.error} title="Skip failed" />{/if}

	<Section title="Progress">
		{#if ps.length}
			<ProgressTable rows={ps} />
		{:else}
			<Empty>No process has recorded how far it is yet.</Empty>
		{/if}
	</Section>

	{#each ps as p (p.name)}<Outstanding progress={p} />{/each}

	{#if parked}
		<Section title="Parked streams">
			<p class="text-muted-foreground">
				Each has an event that failed, or that waits for a View or a later release, and its later events wait for it. The reactor goes on with the other streams. {#if paused}Resuming
					the reactor retries them all.{:else}A stream without a next retry waits until you skip its event, or pause and
					resume the reactor.{/if}
			</p>
			{#if streams.error}
				<Failure error={streams.error} title="Listing its parked streams failed" />
			{:else if !streams.value}
				<Skeleton class="h-20 rounded-lg" />
			{:else}
				<div class="overflow-x-auto rounded-lg border">
					<Table.Root class="min-w-[760px]">
						<Table.Header class="bg-muted">
							<Table.Row>
								<Table.Head class="ps-4">Stream</Table.Head>
								<Table.Head class="text-end">Version</Table.Head>
								<Table.Head class="text-end">Failures</Table.Head>
								<Table.Head>Since</Table.Head>
								<Table.Head>Next retry</Table.Head>
								<Table.Head>Error</Table.Head>
								<Table.Head class="pe-4"><span class="sr-only">Actions</span></Table.Head>
							</Table.Row>
						</Table.Header>
						<Table.Body>
							{#each streams.value as s (`${s.streamType}/${s.streamId}`)}
								<Table.Row>
									<Table.Cell class="max-w-[18rem] truncate ps-4 font-mono" title="{s.streamType}/{s.streamId}">
										{#if readable(s.streamType)}<a class="link" href={links.streams(s.streamType, s.streamId)}
												>{s.streamType}/{s.streamId}</a
											>{:else}{s.streamType}/{s.streamId}{/if}
									</Table.Cell>
									<Table.Cell class="text-end font-mono tabular-nums">
										{#if s.position}<a class="link" href={links.event(s.position)}>{s.version}</a>{:else}{s.version}{/if}
									</Table.Cell>
									{#if s.position}
										<Table.Cell class="text-end font-mono tabular-nums">{s.waiting ? 'waiting' : count(s.failures)}</Table.Cell>
										<Table.Cell>{clock(s.since)}</Table.Cell>
										<Table.Cell>{paused ? 'after a resume' : s.retryAt ? clock(s.retryAt) : 'none'}</Table.Cell>
										<Table.Cell class="max-w-[24rem] truncate font-mono text-xs" title={s.error}>{s.error}</Table.Cell>
										<Table.Cell class="pe-4 text-end">
											<Confirm
												action="Skip"
												variant="destructive"
												disabled={paused || skip.busy || skip.denied}
												onopen={() => (skipping = { name, position: s.position })}
												onconfirm={onSkip}
											>
												{#snippet trigger()}<SkipForwardIcon />Skip{/snippet}
												{#snippet title()}Skip event <span class="font-mono">{s.position}</span>?{/snippet}
												<span class="font-mono">{name}</span> records it as skipped and goes on with the later events of
												this stream. It never handles the event again.
											</Confirm>
										</Table.Cell>
									{:else}
										<Table.Cell colspan={5} class="text-muted-foreground pe-4">Catching up</Table.Cell>
									{/if}
								</Table.Row>
							{/each}
						</Table.Body>
					</Table.Root>
				</div>
			{/if}
		</Section>
	{/if}

	<Section title="Timers">
		<p class="text-muted-foreground">
			The commands its reactions scheduled with Schedule, the soonest first. A process running the application sends
			each when it is due; a later reaction can move or cancel it by its id. Commands scheduled with ScheduleAt belong
			to no reactor, and are listed only under Scheduled commands.
		</p>
		{#if timers.error}
			<Failure error={timers.error} title="Listing its timers failed" />
		{:else if !timers.value}
			<Skeleton class="h-20 rounded-lg" />
		{:else if !timers.value.length}
			<Empty>No timer of <span class="font-mono">{name}</span> is set.</Empty>
		{:else}
			<div class="overflow-x-auto rounded-lg border">
				<Table.Root>
					<Table.Header class="bg-muted">
						<Table.Row>
							<Table.Head class="ps-4">Timer id</Table.Head>
							<Table.Head>Command</Table.Head>
							<Table.Head>Due</Table.Head>
							<Table.Head class="pe-4">State</Table.Head>
						</Table.Row>
					</Table.Header>
					<Table.Body>
						{#each timers.value as c (c.key)}
							<Table.Row>
								<Table.Cell class="max-w-[18rem] truncate ps-4 font-mono" title={c.timerId}>{c.timerId}</Table.Cell>
								<Table.Cell class="font-mono">{c.command}</Table.Cell>
								<Table.Cell>{clock(c.dueAt)}</Table.Cell>
								<Table.Cell class="pe-4">
									<ScheduledState command={c} />
								</Table.Cell>
							</Table.Row>
						{/each}
					</Table.Body>
				</Table.Root>
			</div>
		{/if}
		{#if timers.value?.length === timersShown}
			<p class="text-muted-foreground text-sm">The {timersShown} to be sent soonest are shown.</p>
		{/if}
		<a class="link text-sm" href={links.scheduled(undefined, name)}>Its timers in Scheduled commands</a>
	</Section>
{/if}
