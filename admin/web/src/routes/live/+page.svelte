<script lang="ts">
	import ChevronRightIcon from '@lucide/svelte/icons/chevron-right';
	import EraserIcon from '@lucide/svelte/icons/eraser';
	import PauseIcon from '@lucide/svelte/icons/pause';
	import PlayIcon from '@lucide/svelte/icons/play';
	import { Code, ConnectError } from '@connectrpc/connect';
	import { untrack } from 'svelte';
	import { goto } from '$app/navigation';
	import { page } from '$app/state';
	import Empty from '#lib/components/console/empty.svelte';
	import CaseBadge from '#lib/components/console/case-badge.svelte';
	import EventDetail from '#lib/components/console/event-detail.svelte';
	import Failure from '#lib/components/console/failure.svelte';
	import PageHeader from '#lib/components/console/page-header.svelte';
	import Term from '#lib/components/console/term.svelte';
	import { Badge } from '#lib/components/ui/badge/index.js';
	import { Button } from '#lib/components/ui/button/index.js';
	import { Label } from '#lib/components/ui/label/index.js';
	import * as Select from '#lib/components/ui/select/index.js';
	import * as Table from '#lib/components/ui/table/index.js';
	import { admin, clock, count, denied, eventCase, message, notFound } from '#lib/api.js';
	import { auth } from '#lib/auth.svelte.js';
	import { links } from '#lib/links.js';
	import { live } from '#lib/live.svelte.js';
	import type { AdminEvent } from '#gen/urdr/v1/admin_pb.js';

	// latest is how many of the latest events a watch looks at when it
	// begins, and keep how many events the page shows at most.
	const latest = 20;
	const keep = 500;
	const every = 'every';

	const readable = $derived(live.app?.streamTypes.filter((t) => t.readable) ?? []);
	const type = $derived(page.url.searchParams.get('type') ?? '');

	let events = $state.raw<AdminEvent[]>([]);
	let open = $state<string>();
	let paused = $state(false);
	// The watch's state, and why it failed: a failure that waiting does not
	// mend ends it.
	let watching = $state<'connecting' | 'watching' | 'retrying' | 'failed'>('connecting');
	let error = $state.raw<unknown>();
	let retryAt = $state(0);
	// The opaque cursor from the last event or checkpoint the watch was sent,
	// to resume from; empty begins at the latest events.
	let cursor = '';

	// The events arrived since the page was last drawn, the oldest first,
	// shown once a frame so that a burst of them does not draw the table
	// for each.
	let arrived: AdminEvent[] = [];
	let frame = 0;
	function add(e: AdminEvent) {
		arrived.push(e);
		if (arrived.length > keep) arrived = arrived.slice(-keep);
		frame ||= requestAnimationFrame(show);
	}
	function show() {
		frame = 0;
		const shown = new Set(events.map((e) => e.event?.eventKey));
		const fresh = arrived
			.filter((e) => {
				const k = e.event?.eventKey;
				return k !== undefined && !shown.has(k) && shown.add(k);
			})
			.reverse();
		arrived = [];
		events = [...fresh, ...events].slice(0, keep);
	}
	function clear() {
		cancelAnimationFrame(frame);
		frame = 0;
		arrived = [];
		events = [];
		open = undefined;
	}

	// sleep waits for the delay, or until the signal aborts.
	function sleep(delay: number, signal: AbortSignal): Promise<void> {
		return new Promise((resolve) => {
			const done = () => {
				clearTimeout(t);
				signal.removeEventListener('abort', done);
				resolve();
			};
			const t = setTimeout(done, delay);
			signal.addEventListener('abort', done);
		});
	}

	async function watch(streamType: string, signal: AbortSignal) {
		let delay = 1000;
		watching = 'connecting';
		error = undefined;
		while (!signal.aborted) {
			const began = Date.now();
			try {
				const req = { streamTypes: streamType ? [streamType] : [], cursor, latest: cursor ? 0 : latest };
				for await (const res of admin.watchEvents(req, { signal })) {
					if (signal.aborted) return;
					if (res.cursor) cursor = res.cursor;
					if (res.event?.event) {
						add(res.event);
						// Only an event shows the watch gets past where it failed.
						delay = 1000;
					}
					watching = 'watching';
					error = undefined;
				}
				// The server stopped; another may answer.
			} catch (err) {
				if (signal.aborted) return;
				error = err;
				if (denied(err) || notFound(err)) {
					watching = 'failed';
					return;
				}
				if (err instanceof ConnectError && err.code === Code.InvalidArgument && cursor) {
					// The cursor is no longer valid (e.g. another database):
					// begin again at the latest.
					cursor = '';
					continue;
				}
			}
			if (signal.aborted) return;
			// A watch that stayed up a while was not failing.
			if (Date.now() - began > 60_000) delay = 1000;
			watching = 'retrying';
			retryAt = Date.now() + delay;
			await sleep(delay, signal);
			delay = Math.min(delay * 2, 30_000);
		}
	}

	// Watch while not paused, under a new token, and from the latest events
	// when the stream type changes or after a pause, which could have let
	// more events be appended than the page shows.
	let shownFor: string | undefined;
	$effect(() => {
		const t = type;
		void auth.changes;
		untrack(() => {
			if (t !== shownFor) {
				shownFor = t;
				clear();
				cursor = '';
			}
		});
		if (paused) {
			untrack(() => (cursor = ''));
			return;
		}
		const stop = new AbortController();
		untrack(() => void watch(t, stop.signal));
		return () => stop.abort();
	});

	function choose(value: string) {
		void goto(links.live(value === every ? undefined : value));
	}
</script>

<PageHeader
	title="Live events"
	lead={`Events as they are appended, the newest first: from among the ${latest} latest of every stream type when it begins, and at most ${keep}. Select an event to show its JSON.`}
/>

{#if live.app && !readable.length}
	<Empty>No stream type can be read here: the admin server reads only the stream types AdminStreams names.</Empty>
{:else}
	<div class="flex flex-wrap items-end gap-4">
		<div class="flex w-52 flex-col gap-2">
			<Label for="live-type">Stream type</Label>
			<Select.Root type="single" value={type || every} onValueChange={choose}>
				<Select.Trigger id="live-type" class="w-full {type ? 'font-mono' : ''}">{type || 'Every stream type'}</Select.Trigger>
				<Select.Content>
					<Select.Item value={every} label="Every stream type">Every stream type</Select.Item>
					{#each readable as t (t.name)}
						<Select.Item value={t.name} label={t.name} class="font-mono">{t.name}</Select.Item>
					{/each}
				</Select.Content>
			</Select.Root>
		</div>
		<Button variant="outline" onclick={() => (paused = !paused)}>
			{#if paused}<PlayIcon />Resume{:else}<PauseIcon />Pause{/if}
		</Button>
		<Button variant="outline" disabled={!events.length} onclick={clear}>
			<EraserIcon />Clear
		</Button>
		<span class="text-muted-foreground flex h-9 items-center gap-2" role="status">
			{#if paused}
				<span class="bg-muted-foreground size-2 rounded-full"></span>Paused; resuming begins again at the latest events
			{:else if watching === 'watching'}
				<span class="bg-success size-2 animate-pulse rounded-full"></span>Watching
			{:else if watching === 'connecting'}
				<span class="bg-muted-foreground size-2 rounded-full"></span>Connecting
			{:else if watching === 'retrying'}
				<span class="bg-warning size-2 rounded-full"></span>
				<span class="max-w-[36rem] truncate" title={error ? message(error) : undefined}>
					{error ? `Watching failed (${message(error)})` : 'The server ended the watch'}; trying again
					{retryAt > live.now ? `in ${Math.ceil((retryAt - live.now) / 1000)} s` : 'now'}
				</span>
			{/if}
		</span>
	</div>

	{#if watching === 'failed' && error}
		<Failure {error} title="Watching the events failed" />
	{:else if !events.length}
		<Empty>
			{watching === 'watching' ? `No event${type ? ` of ${type}` : ''} yet; new ones show here as they are appended.` : 'Waiting for the events.'}
		</Empty>
	{:else}
		<div class="overflow-x-auto rounded-lg border">
			<Table.Root class="min-w-[860px]">
				<Table.Header class="bg-muted">
					<Table.Row>
						<Table.Head class="w-8 ps-4"><span class="sr-only">Show</span></Table.Head>
						<Table.Head class="text-end"><Term term="eventKey">Event key</Term></Table.Head>
						<Table.Head>Stream</Table.Head>
						<Table.Head class="text-end">Version</Table.Head>
						<Table.Head>Recorded</Table.Head>
						<Table.Head>Event</Table.Head>
						<Table.Head class="pe-4">Actor</Table.Head>
					</Table.Row>
				</Table.Header>
				<Table.Body>
					{#each events as a (a.event?.eventKey)}
						{@const e = a.event}
						{#if e}
							<Table.Row
								data-state={open === e.eventKey ? 'selected' : undefined}
								class="cursor-pointer"
								onclick={() => (open = open === e.eventKey ? undefined : e.eventKey)}
							>
								<Table.Cell class="ps-4">
									<Button variant="ghost" size="icon-sm" aria-expanded={open === e.eventKey} aria-label="Show the event">
										<ChevronRightIcon class={open === e.eventKey ? 'rotate-90 transition-transform' : 'transition-transform'} />
									</Button>
								</Table.Cell>
								<Table.Cell class="text-end font-mono tabular-nums">{e.eventKey}</Table.Cell>
								<Table.Cell class="max-w-[16rem] truncate font-mono">
									<a class="link" href={links.streams(e.streamType, e.streamId)} onclick={(ev) => ev.stopPropagation()}>
										{e.streamType}
										{e.streamId}
									</a>
								</Table.Cell>
								<Table.Cell class="text-end font-mono tabular-nums">{count(e.version)}</Table.Cell>
								<Table.Cell>{clock(e.recordedAt)}</Table.Cell>
								<Table.Cell>
									{#if eventCase(a.json)}<CaseBadge name={eventCase(a.json) ?? ''} streamType={e.streamType} />{:else}<Badge variant="outline">unknown</Badge>{/if}
								</Table.Cell>
								<Table.Cell class="pe-4">{e.metadata?.actor || '–'}</Table.Cell>
							</Table.Row>
							{#if open === e.eventKey}
								<Table.Row data-state="selected" class="hover:bg-muted">
									<Table.Cell colspan={7} class="px-4 pt-0 pb-4 whitespace-normal">
										<div class="bg-background rounded-lg border p-4"><EventDetail event={a} stream={false} /></div>
									</Table.Cell>
								</Table.Row>
							{/if}
						{/if}
					{/each}
				</Table.Body>
			</Table.Root>
		</div>
	{/if}
{/if}
