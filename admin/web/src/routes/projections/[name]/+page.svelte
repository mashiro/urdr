<script lang="ts">
	import CircleAlertIcon from '@lucide/svelte/icons/circle-alert';
	import PlayIcon from '@lucide/svelte/icons/play';
	import RefreshCwIcon from '@lucide/svelte/icons/refresh-cw';
	import RotateCcwIcon from '@lucide/svelte/icons/rotate-ccw';
	import SkipForwardIcon from '@lucide/svelte/icons/skip-forward';
	import { page } from '$app/state';
	import { toast } from 'svelte-sonner';
	import Term from '#lib/components/console/term.svelte';
	import { Progress as Bar } from '#lib/components/ui/progress/index.js';
	import { streamColor } from '#lib/look.js';
	import { cn } from '#lib/utils.js';
	import Confirm from '#lib/components/console/confirm.svelte';
	import Empty from '#lib/components/console/empty.svelte';
	import EventDetail from '#lib/components/console/event-detail.svelte';
	import Failure from '#lib/components/console/failure.svelte';
	import ProgressState from '#lib/components/console/progress-state.svelte';
	import RequestTable from '#lib/components/console/request-table.svelte';
	import Stat from '#lib/components/console/stat.svelte';
	import * as Alert from '#lib/components/ui/alert/index.js';
	import { Badge } from '#lib/components/ui/badge/index.js';
	import { Button } from '#lib/components/ui/button/index.js';
	import * as Card from '#lib/components/ui/card/index.js';
	import { Skeleton } from '#lib/components/ui/skeleton/index.js';
	import { admin, ago, clock, count, lag, notFound } from '#lib/api.js';
	import { links } from '#lib/links.js';
	import { done as passed, live, readable } from '#lib/live.svelte.js';
	import { auth } from '#lib/auth.svelte.js';
	import { Action, Query } from '#lib/query.svelte.js';
	import type { AdminEvent, Request } from '#gen/urdr/v1/admin_pb.js';

	const name = $derived(page.params.name ?? '');
	const projection = $derived(live.app?.projections.find((p) => p.name === name));
	const progress = $derived(live.status?.projections.find((p) => p.name === name));
	const types = $derived((live.app?.streamTypes ?? []).map((t) => t.name));
	const failing = $derived(progress && (progress.stopped || progress.error) ? progress.failing : '');

	const event = new Query<AdminEvent | undefined>();
	$effect(() => {
		void auth.changes;
		const eventKey = failing;
		if (eventKey) void event.run(async () => (await admin.getEvent({ eventKey })).event, eventKey);
	});

	const requests = new Query<Request[]>();
	$effect(() => {
		void live.updated;
		const n = name;
		void requests.run(async () => (await admin.listRequests({ name: n, limit: 5 })).requests, n);
	});

	// SvelteKit keeps the page for another projection, so the actions are
	// new for each: what was done to the last one, and a reply that comes
	// after leaving it, does not show for this one.
	const actions = $derived.by(() => {
		void name;
		return { resume: new Action(), skip: new Action(), rebuild: new Action() };
	});
	const resume = $derived(actions.resume);
	const skip = $derived(actions.skip);
	const rebuild = $derived(actions.rebuild);
	let requested = $state<{ name: string; id: bigint }>();
	// The event the operator was shown when they chose to skip it, so that
	// one it stopped on since is not skipped unseen.
	let skipping = $state('');

	async function done() {
		await live.refresh();
	}
	async function onResume() {
		const n = name;
		if ((await resume.run(() => admin.resumeProjection({ name: n }))) !== undefined) {
			toast.success(`Resumed ${n}`, { description: 'It tries the event it stopped on again.' });
			await done();
		}
	}
	async function onSkip() {
		const [n, eventKey] = [name, skipping];
		if ((await skip.run(() => admin.skipFailedEvent({ name: n, eventKey }))) !== undefined) {
			toast.success(eventKey ? `Skipped event ${eventKey}` : 'Skipped the failing event', {
				description: `${n} goes on with the next event.`
			});
			await done();
		}
	}
	async function onRebuild() {
		const n = name;
		const res = await rebuild.run(() => admin.rebuildProjection({ name: n }));
		if (res) {
			requested = { name: n, id: res.requestId };
			toast.success(`Rebuild of ${n} requested`, { description: `Request ${count(res.requestId)}: a process running it claims and runs it.` });
			await done();
		}
	}
</script>

{#if !live.app}
	<Skeleton class="h-10 w-64" />
{:else if !projection}
	<Empty>
		No projection is named <span class="font-mono">{name}</span>.
		<a class="link" href={links.projections()}>See the projections</a>.
	</Empty>
{:else}
	<div class="flex flex-wrap items-center gap-2">
		<h1 class="me-1 font-mono text-2xl font-semibold">{projection.name}</h1>
		{#if progress}<ProgressState {progress} short />{/if}
		<Badge variant="secondary">{projection.background ? 'Background' : 'Inline'}</Badge>
		{#if projection.rebuildable}<Badge variant="secondary">Rebuildable</Badge>{/if}
	</div>
	{#if projection.streamTypes.length}
		<p class="text-muted-foreground -mt-3 flex flex-wrap items-center gap-2 text-sm">
			Applies the events of
			{#each projection.streamTypes as t (t)}
				<a class={cn('inline-flex items-center gap-1 font-mono', readable(t) && 'link')} href={readable(t) ? links.streamList(t) : undefined}>
					<span class="size-2 rounded-sm" style="background: {streamColor(types, t)}"></span>{t}
				</a>
			{/each}
			· <a class="link" href={links.map()}>see the application map</a>
		</p>
	{/if}

	{#if progress}
		<section aria-label="Progress" class="grid grid-cols-1 gap-4 sm:grid-cols-2 xl:grid-cols-4">
			<Stat label="Total events" note="passed across all shards">
				{#snippet help()}<Term term="totalEvents">Total events</Term>{/snippet}
				{count(progress.totalEvents)}
			</Stat>
			<Stat label="Behind" note="events" tone={progress.behind > 0n ? (progress.stopped ? 'bad' : 'warn') : 'ok'}>
				{#snippet help()}<Term term="behind">Behind</Term>{/snippet}
				{count(progress.behind)}
			</Stat>
			<Stat label="Oldest unseen" note={progress.behind > 0n ? 'since it was stored' : 'caught up'}>
				{#snippet help()}<Term term="lag">Oldest unseen</Term>{/snippet}
				{progress.behind > 0n ? lag(progress.lag) : '–'}
			</Stat>
			<Stat label="Skipped" note="events given up on" tone={progress.skipped ? 'warn' : 'default'}>
				{#snippet help()}<Term term="skipped">Skipped</Term>{/snippet}
				{#if progress.skipped}
					<a class="link" href={links.skipped(name)}>{count(progress.skipped)}</a>
				{:else}0{/if}
			</Stat>
		</section>
		<div class="flex items-center gap-3">
			<Bar
				value={passed(progress)}
				class={cn(
					'h-2.5',
					progress.stopped ? '*:bg-destructive' : progress.error ? '*:bg-warning' : progress.behind > 0n ? '*:bg-info' : '*:bg-success'
				)}
				aria-label="{passed(progress).toFixed(1)}% of the events applied"
			/>
			<span class="text-muted-foreground shrink-0 text-sm tabular-nums">{passed(progress).toFixed(1)}% applied</span>
		</div>

		{#if progress.stopped || progress.error}
			<Alert.Root
				variant={progress.stopped ? 'destructive' : 'default'}
				class={progress.stopped ? 'border-destructive/40 bg-destructive/5' : 'border-warning/50 bg-warning/5'}
			>
				{#if progress.stopped}<CircleAlertIcon />{:else}<RefreshCwIcon class="text-warning" />{/if}
				<Alert.Title>
					{progress.stopped ? 'Stopped' : 'Failing, retrying'}
					{#if progress.failing}on event <span class="font-mono">{progress.failing}</span>{/if}
				</Alert.Title>
				<Alert.Description>
					<p>
						Since {clock(progress.since)} ({ago(progress.since, live.now)}).
						{progress.stopped
							? 'Fix the cause and resume, or skip the event.'
							: 'It tries the event again by itself, until it succeeds or you skip the event.'}
					</p>
					<pre
						class="bg-muted text-foreground w-full overflow-x-auto rounded-md px-4 py-3 font-mono text-[13px] whitespace-pre-wrap">{progress.error}</pre>
				</Alert.Description>
			</Alert.Root>

			<Card.Root>
				<Card.Header>
					<Card.Title>The failing event</Card.Title>
					{#if event.value?.event}
						<Card.Description>
							Stream <a class="link font-mono" href={links.streams(event.value.event.streamType, event.value.event.streamId)}
								>{event.value.event.streamType} {event.value.event.streamId}</a
							>, version {count(event.value.event.version)}
						</Card.Description>
					{/if}
				</Card.Header>
				<Card.Content>
					{#if !failing}
						<p class="text-muted-foreground">The process did not record which event it fails on.</p>
					{:else if event.error}
						{#if notFound(event.error)}
							<p class="text-muted-foreground">
								Event <span class="font-mono">{failing}</span> cannot be read here: the admin server reads only the stream types
								AdminStreams names.
							</p>
						{:else}
							<Failure error={event.error} title="Reading the event failed" />
						{/if}
					{:else if event.value}
						<EventDetail event={event.value} stream={false} />
					{:else}
						<Skeleton class="h-32" />
					{/if}
				</Card.Content>
				{#if progress.stopped || progress.error}
					<Card.Footer class="flex flex-wrap items-center gap-2">
						{#if progress.stopped}
							<Button onclick={onResume} disabled={resume.busy || resume.denied}><PlayIcon />Resume</Button>
						{/if}
						<Confirm
							action="Skip"
							variant="destructive"
							disabled={skip.busy || skip.denied}
							onopen={() => (skipping = failing)}
							onconfirm={onSkip}
						>
							{#snippet trigger()}<SkipForwardIcon />Skip this event{/snippet}
							{#snippet title()}
								{#if skipping}Skip event <span class="font-mono">{skipping}</span>?{:else}Skip the event it fails on?{/if}
							{/snippet}
							<span class="font-mono">{name}</span> records it as skipped and goes on with the next event. You can retry
							it later from Skipped events. If it fails on another event since, nothing is skipped.
						</Confirm>
						<span class="text-muted-foreground ms-2 text-xs">
							{progress.stopped
								? 'Resume tries the event again. Skip records it as skipped and goes on.'
								: 'Skip records it as skipped and goes on.'}
						</span>
					</Card.Footer>
				{/if}
			</Card.Root>
			{#if resume.error}<Failure error={resume.error} title="Resume failed" />{/if}
			{#if skip.error}<Failure error={skip.error} title="Skip failed" />{/if}
		{/if}
	{:else if projection.background && live.status}
		<p class="text-muted-foreground">No process has recorded how far it is yet.</p>
	{:else if !projection.background}
		<p class="text-muted-foreground">
			An inline projection is applied in the transaction of each command that appends its events, so it has no separate
			progress of its own: it is never behind, and when it fails the command fails and none of its events is stored, so it skips no event.
		</p>
	{/if}

	<Card.Root>
		<Card.Header>
			<Card.Title>Rebuild</Card.Title>
			<Card.Description>
				{#if projection.rebuildable}
					Empties the projection's tables and applies every event again.
					{projection.background
						? `A process running ${name} does it; queries read partial results until it catches up.`
						: 'A process running the application does it in one transaction, and commands wait until it finishes.'}
				{:else}
					It cannot be rebuilt: it was registered without WithReset.
				{/if}
			</Card.Description>
			{#if projection.rebuildable}
				<Card.Action>
					<Confirm
						action="Rebuild"
						variant="destructive"
						typed={name}
						disabled={rebuild.busy || rebuild.denied}
						onconfirm={onRebuild}
					>
						{#snippet trigger()}<RotateCcwIcon />Rebuild…{/snippet}
						{#snippet title()}Rebuild <span class="font-mono">{name}</span>?{/snippet}
						Its tables are emptied and every event is applied again.
						{projection.background
							? 'Queries read partial results until it catches up.'
							: 'Commands wait until it finishes.'}
						This cannot be undone.
					</Confirm>
				</Card.Action>
			{/if}
		</Card.Header>
		{#if rebuild.error || requested?.name === name}
			<Card.Content class="flex flex-col gap-4">
				{#if rebuild.error}<Failure error={rebuild.error} title="Requesting the rebuild failed" />{/if}
				{#if requested?.name === name}
					<p>
						Rebuild requested as request {count(requested.id)}. A process running
						{projection.background ? name : 'the application'} claims and runs it.
					</p>
				{/if}
			</Card.Content>
		{/if}
	</Card.Root>

	{#if requests.value?.length}
		<Card.Root>
			<Card.Header>
				<Card.Title>Requests</Card.Title>
				<Card.Description>Its latest rebuilds, retries, resumes and skips.</Card.Description>
			</Card.Header>
			<Card.Content class="flex flex-col gap-4">
				<RequestTable requests={requests.value} compact />
				<a class="link text-sm" href={links.requests(name)}>Every request for {name}</a>
			</Card.Content>
		</Card.Root>
	{/if}
{/if}
