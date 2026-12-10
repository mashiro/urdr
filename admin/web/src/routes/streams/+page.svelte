<script lang="ts">
	import BookOpenIcon from '@lucide/svelte/icons/book-open';
	import ChevronRightIcon from '@lucide/svelte/icons/chevron-right';
	import SearchIcon from '@lucide/svelte/icons/search';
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
	import { Checkbox } from '#lib/components/ui/checkbox/index.js';
	import { Input } from '#lib/components/ui/input/index.js';
	import { Label } from '#lib/components/ui/label/index.js';
	import * as Select from '#lib/components/ui/select/index.js';
	import { Skeleton } from '#lib/components/ui/skeleton/index.js';
	import * as Table from '#lib/components/ui/table/index.js';
	import { admin, ago, clock, count, eventCase } from '#lib/api.js';
	import { links } from '#lib/links.js';
	import { auth } from '#lib/auth.svelte.js';
	import { live } from '#lib/live.svelte.js';
	import { streamColor } from '#lib/look.js';
	import type { AdminEvent, StreamSummary } from '#gen/urdr/v1/admin_pb.js';

	// pageSize is how many events, or streams, one read returns.
	const pageSize = 50;

	const readable = $derived(live.app?.streamTypes.filter((t) => t.readable) ?? []);
	const types = $derived((live.app?.streamTypes ?? []).map((t) => t.name));
	const query = $derived(page.url.searchParams);
	const type = $derived(query.get('type') ?? '');
	const id = $derived(query.get('id') ?? '');
	const oldest = $derived(query.get('order') === 'oldest');
	const prefix = $derived(query.get('prefix') ?? '');
	// listType is the type whose streams are listed while no stream is open.
	const listType = $derived(type || readable[0]?.name || '');
	const listable = $derived(readable.some((t) => t.name === listType));

	// The form, filled from the URL whenever it changes.
	let formType = $state('');
	let formId = $state('');
	let formNewest = $state(true);
	$effect(() => {
		const [t, i, o] = [type, id || prefix, oldest];
		untrack(() => {
			formType = t || readable[0]?.name || '';
			formId = i;
			formNewest = !o;
		});
	});
	$effect(() => {
		if (!formType && readable[0]) formType = readable[0].name;
	});

	function read(e: SubmitEvent) {
		e.preventDefault();
		if (!formType || !formId) return;
		// The same stream again: read it again, for events appended since.
		if (formType === type && formId === id && formNewest === !oldest) void load(true);
		else void goto(links.streams(formType, formId, !formNewest));
	}

	// find lists the streams whose ids begin with what the form has.
	function find() {
		if (!formType) return;
		if (!id && formType === listType && formId === prefix) void loadList(true);
		else void goto(links.streamList(formType, formId));
	}

	// chooseType lists the streams of the type chosen, unless a stream is
	// open.
	function chooseType(t: string) {
		if (!id && t !== listType) void goto(links.streamList(t, formId));
	}

	let streams = $state.raw<StreamSummary[]>([]);
	let listError = $state.raw<unknown>();
	let listLoading = $state(false);
	let listMore = $state(false);
	let listRun = 0;

	// loadList reads the next page of the list, after the streams read so
	// far.
	async function loadList(reset: boolean) {
		const r = ++listRun;
		const after = reset ? '' : (streams.at(-1)?.streamId ?? '');
		if (reset) streams = [];
		listLoading = true;
		listError = undefined;
		try {
			const res = await admin.listStreams({ streamType: listType, idPrefix: prefix, afterId: after, limit: pageSize });
			if (r !== listRun) return;
			streams = [...streams, ...res.streams];
			listMore = res.streams.length === pageSize;
		} catch (err) {
			if (r === listRun) listError = err;
		} finally {
			if (r === listRun) listLoading = false;
		}
	}

	$effect(() => {
		void auth.changes;
		// listable and listType keep their values when the registrations are
		// read again, so that this does not run again then.
		if (!id && listable) {
			void [listType, prefix];
			void loadList(true);
		}
	});

	let events = $state.raw<AdminEvent[]>([]);
	let error = $state.raw<unknown>();
	let loading = $state(false);
	let more = $state(false);
	let open = $state<string>();
	let run = 0;

	// load reads the next page of the stream, after the events read so far.
	async function load(reset: boolean) {
		const r = ++run;
		const last = reset ? undefined : events.at(-1)?.event?.version;
		if (reset) {
			events = [];
			open = undefined;
		}
		loading = true;
		error = undefined;
		try {
			const res = await admin.readStream({
				streamType: type,
				streamId: id,
				limit: pageSize,
				newest: !oldest,
				before: !oldest && last ? last : 0n,
				after: oldest && last ? last : 0n
			});
			if (r !== run) return;
			events = [...events, ...res.events];
			more = res.events.length === pageSize && !(!oldest && res.events.at(-1)?.event?.version === 1n);
		} catch (err) {
			if (r === run) error = err;
		} finally {
			if (r === run) loading = false;
		}
	}

	$effect(() => {
		void auth.changes;
		if (type && id) {
			void oldest;
			void load(true);
		}
	});

	const first = $derived(events[0]?.event?.version);
	const last = $derived(events.at(-1)?.event?.version);
	const known = $derived(!type || readable.some((t) => t.name === type));
	// cases counts the events read so far by case, the most first.
	const cases = $derived.by(() => {
		const m = new Map<string, number>();
		for (const a of events) {
			const c = eventCase(a.json) ?? 'unknown';
			m.set(c, (m.get(c) ?? 0) + 1);
		}
		return [...m].sort((a, b) => b[1] - a[1]);
	});
</script>

<PageHeader
	title="Streams"
	lead="Find streams by the beginning of their ids, and read their events. Select an event to show its JSON."
>
	{#if type && id}<Button variant="outline" size="sm" href={links.streamList(type)}>All {type} streams</Button>{/if}
</PageHeader>

{#if live.app && !readable.length}
	<Empty>No stream type can be read here: the admin server reads only the stream types AdminStreams names.</Empty>
{:else}
	<form class="flex flex-wrap items-end gap-4" onsubmit={read}>
		<div class="flex w-44 flex-col gap-2">
			<Label for="stream-type">Stream type</Label>
			<Select.Root type="single" bind:value={formType} onValueChange={chooseType}>
				<Select.Trigger id="stream-type" class="w-full font-mono">{formType || 'Choose'}</Select.Trigger>
				<Select.Content>
					{#each readable as t (t.name)}
						<Select.Item value={t.name} label={t.name} class="font-mono">{t.name}</Select.Item>
					{/each}
				</Select.Content>
			</Select.Root>
		</div>
		<div class="flex min-w-60 flex-1 flex-col gap-2">
			<Label for="stream-id">Stream id</Label>
			<Input id="stream-id" class="font-mono" autocomplete="off" spellcheck={false} bind:value={formId} />
		</div>
		<div class="flex h-9 items-center gap-2">
			<Checkbox id="newest" bind:checked={formNewest} />
			<Label for="newest">Newest first</Label>
		</div>
		<Button type="submit" disabled={!formType || !formId}><BookOpenIcon />Read</Button>
		<Button type="button" variant="outline" disabled={!formType} onclick={find}><SearchIcon />Find streams</Button>
	</form>

	{#if type && id}
		{#if !known && live.app}
			<Empty>No stream type <span class="font-mono">{type}</span> can be read here.</Empty>
		{:else if error}
			<Failure {error} title="Reading the stream failed" />
		{:else if loading && !events.length}
			<Skeleton class="h-40 rounded-lg" />
		{:else if !events.length}
			<Empty>The stream <span class="font-mono">{type} {id}</span> has no events.</Empty>
		{:else}
			<div class="bg-card flex flex-wrap items-center gap-x-6 gap-y-2 rounded-lg border px-4 py-3">
				<div class="flex items-center gap-2">
					<span class="size-3 rounded-sm" style="background: {streamColor(types, type)}"></span>
					<span class="font-mono font-semibold">{type} {id}</span>
				</div>
				<div class="text-muted-foreground text-sm">
					{#if !oldest && first}Latest version <span class="text-foreground font-mono">{count(first)}</span> ·{/if}
					{count(events.length)} events read
				</div>
				<div class="flex flex-wrap items-center gap-1.5">
					{#each cases as [c, n] (c)}
						<span class="inline-flex items-center gap-1">
							<CaseBadge name={c} streamType={type} /><span class="text-muted-foreground text-xs tabular-nums">×{n}</span>
						</span>
					{/each}
				</div>
			</div>
			<div class="overflow-x-auto rounded-lg border">
				<Table.Root class="min-w-[760px]">
					<Table.Header class="bg-muted">
						<Table.Row>
							<Table.Head class="w-8 ps-4"><span class="sr-only">Show</span></Table.Head>
							<Table.Head class="text-end">Version</Table.Head>
							<Table.Head class="text-end"><Term term="eventKey">Event key</Term></Table.Head>
							<Table.Head>Recorded</Table.Head>
							<Table.Head>Event</Table.Head>
							<Table.Head>Command</Table.Head>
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
										<Button
											variant="ghost"
											size="icon-sm"
											aria-expanded={open === e.eventKey}
											aria-label="Show the event"
										>
											<ChevronRightIcon class={open === e.eventKey ? 'rotate-90 transition-transform' : 'transition-transform'} />
										</Button>
									</Table.Cell>
									<Table.Cell class="text-end font-mono tabular-nums">{count(e.version)}</Table.Cell>
									<Table.Cell class="text-end font-mono tabular-nums">{e.eventKey}</Table.Cell>
									<Table.Cell>{clock(e.recordedAt)}</Table.Cell>
									<Table.Cell>
										{#if eventCase(a.json)}<CaseBadge name={eventCase(a.json) ?? ''} streamType={e.streamType} />{:else}<Badge variant="outline">unknown</Badge>{/if}
									</Table.Cell>
									<Table.Cell class="font-mono">{e.metadata?.command || '–'}</Table.Cell>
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
			<div class="flex flex-wrap items-center justify-between gap-3">
				<span class="text-muted-foreground">
					Versions {count(first ?? 0n)} to {count(last ?? 0n)} of <span class="font-mono">{type} {id}</span>.
				</span>
				{#if more}
					<Button variant="outline" size="sm" disabled={loading} onclick={() => load(false)}>
						{oldest ? 'Newer events' : 'Older events'}
					</Button>
				{/if}
			</div>
		{/if}
	{:else if listType}
		{#if !listable && live.app}
			<Empty>No stream type <span class="font-mono">{listType}</span> can be read here.</Empty>
		{:else if listError}
			<Failure error={listError} title="Listing the streams failed" />
		{:else if !live.app || (listLoading && !streams.length)}
			<Skeleton class="h-40 rounded-lg" />
		{:else if !streams.length}
			<Empty>
				No <span class="font-mono">{listType}</span> stream{#if prefix}{' '}whose id begins with
					<span class="font-mono">{prefix}</span>{/if} has events.
			</Empty>
		{:else}
			<div class="overflow-x-auto rounded-lg border">
				<Table.Root class="min-w-[560px]">
					<Table.Header class="bg-muted">
						<Table.Row>
							<Table.Head class="ps-4">Stream id</Table.Head>
							<Table.Head class="text-end">Events</Table.Head>
							<Table.Head class="pe-4">Last event</Table.Head>
						</Table.Row>
					</Table.Header>
					<Table.Body>
						{#each streams as st (st.streamId)}
							<Table.Row>
								<Table.Cell class="max-w-[24rem] truncate ps-4 font-mono" title={st.streamId}>
									<a class="link" href={links.streams(st.streamType, st.streamId)}>{st.streamId}</a>
								</Table.Cell>
								<Table.Cell class="text-end font-mono tabular-nums">{count(st.version)}</Table.Cell>
								<Table.Cell class="pe-4">
									{clock(st.updatedAt)}
									<span class="text-muted-foreground ms-1 text-xs">{ago(st.updatedAt, live.now)}</span>
								</Table.Cell>
							</Table.Row>
						{/each}
					</Table.Body>
				</Table.Root>
			</div>
			<div class="flex flex-wrap items-center justify-between gap-3">
				<span class="text-muted-foreground">
					{count(streams.length)} <span class="font-mono">{listType}</span> streams{#if prefix}{' '}whose ids begin with
						<span class="font-mono">{prefix}</span>{/if}, in the byte order of their ids.
				</span>
				{#if listMore}
					<Button variant="outline" size="sm" disabled={listLoading} onclick={() => loadList(false)}>Later streams</Button>
				{/if}
			</div>
		{/if}
	{/if}
{/if}

