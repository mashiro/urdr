<script lang="ts">
	import ChevronRightIcon from '@lucide/svelte/icons/chevron-right';
	import RotateCcwIcon from '@lucide/svelte/icons/rotate-ccw';
	import { page } from '$app/state';
	import Empty from '#lib/components/console/empty.svelte';
	import EventDetail from '#lib/components/console/event-detail.svelte';
	import Failure from '#lib/components/console/failure.svelte';
	import PageHeader from '#lib/components/console/page-header.svelte';
	import Term from '#lib/components/console/term.svelte';
	import { Button } from '#lib/components/ui/button/index.js';
	import { Skeleton } from '#lib/components/ui/skeleton/index.js';
	import * as Table from '#lib/components/ui/table/index.js';
	import { admin, clock, count, notFound } from '#lib/api.js';
	import { links } from '#lib/links.js';
	import { live, reactorOf } from '#lib/live.svelte.js';
	import { Action, Query } from '#lib/query.svelte.js';
	import type { AdminEvent, SkippedEvent } from '#gen/urdr/v1/admin_pb.js';

	type Row = SkippedEvent & { follower: string };

	const only = $derived(page.url.searchParams.get('name') ?? '');
	// The followers that skipped events: background projections and reactors.
	const followers = $derived.by(() => {
		const s = live.status;
		const names = [
			...(s?.projections ?? []).filter((p) => p.skipped > 0).map((p) => p.name),
			...(s?.reactors ?? []).filter((p) => p.skipped > 0).map(reactorOf)
		];
		return [...new Set(names)].filter((n) => !only || n === only).sort();
	});
	const key = $derived(followers.join('\n'));

	const recorded = (r: Row) => (r.recordedAt ? r.recordedAt.seconds * 1_000_000_000n + BigInt(r.recordedAt.nanos) : 0n);

	const rows = new Query<Row[]>();
	$effect(() => {
		void live.updated;
		const names = key ? key.split('\n') : [];
		void rows.run(async () => {
			const lists = await Promise.all(
				names.map(async (name) =>
					(await admin.listSkippedEvents({ name })).events.map((e) => ({ ...e, follower: name }))
				)
			);
			return lists.flat().sort((a, b) => {
				const ta = recorded(a);
				const tb = recorded(b);
				return ta < tb ? 1 : ta > tb ? -1 : b.eventKey.localeCompare(a.eventKey);
			});
		});
	});

	let open = $state<string>();
	const event = new Query<AdminEvent | undefined>();
	function toggle(r: Row) {
		const id = `${r.follower}@${r.eventKey}`;
		open = open === id ? undefined : id;
		if (open) void event.run(async () => (await admin.getEvent({ eventKey: r.eventKey })).event, r.eventKey);
	}

	const retry = new Action();
	let requested = $state<{ id: bigint; follower: string; eventKey: string }>();
	async function onRetry(r: Row) {
		const res = await retry.run(() => admin.retrySkippedEvent({ name: r.follower, eventKey: r.eventKey }));
		if (res) {
			requested = { id: res.requestId, follower: r.follower, eventKey: r.eventKey };
			await live.refresh();
		}
	}
</script>

<PageHeader
	title="Skipped events"
	lead="Events background projections and reactors gave up on. Retry one once its cause is fixed."
>
	{#if only}<Button variant="outline" size="sm" href={links.skipped()}>Show every follower</Button>{/if}
</PageHeader>

{#if retry.error}<Failure error={retry.error} title="Requesting the retry failed" />{/if}
{#if requested}
	<p>
		Retry of event <span class="font-mono">{requested.eventKey}</span> requested as request
		<a class="link" href={links.requests(requested.follower)}>{count(requested.id)}</a>. A process running
		<span class="font-mono">{requested.follower}</span> claims and runs it.
	</p>
{/if}

{#if rows.error}
	<Failure error={rows.error} title="Listing the skipped events failed" />
{:else if !live.status || (rows.loading && !rows.value)}
	<Skeleton class="h-40 rounded-lg" />
{:else if !rows.value?.length}
	<Empty>{only ? `${only} skipped no event.` : 'No background projection or reactor skipped an event.'}</Empty>
{:else}
	<div class="overflow-x-auto rounded-lg border">
		<Table.Root class="min-w-[760px]">
			<Table.Header class="bg-muted">
				<Table.Row>
					<Table.Head class="w-8 ps-4"><span class="sr-only">Show</span></Table.Head>
					<Table.Head>Follower</Table.Head>
					<Table.Head class="text-end"><Term term="eventKey">Event key</Term></Table.Head>
					<Table.Head>Skipped</Table.Head>
					<Table.Head>Error</Table.Head>
					<Table.Head class="pe-4"><span class="sr-only">Actions</span></Table.Head>
				</Table.Row>
			</Table.Header>
			<Table.Body>
				{#each rows.value as r (`${r.follower}@${r.eventKey}`)}
					{@const id = `${r.follower}@${r.eventKey}`}
					<Table.Row data-state={open === id ? 'selected' : undefined}>
						<Table.Cell class="ps-4">
							<Button
								variant="ghost"
								size="icon-sm"
								aria-expanded={open === id}
								aria-label="Show the event"
								onclick={() => toggle(r)}
							>
								<ChevronRightIcon class={open === id ? 'rotate-90 transition-transform' : 'transition-transform'} />
							</Button>
						</Table.Cell>
						<Table.Cell class="font-mono">
							<a class="link" href={live.app?.reactors.some((x) => x.name === r.follower) ? links.reactor(r.follower) : links.projection(r.follower)}
								>{r.follower}</a
							>
						</Table.Cell>
						<Table.Cell class="text-end font-mono tabular-nums">
							<a class="link" href={links.event(r.eventKey)}>{r.eventKey}</a>
						</Table.Cell>
						<Table.Cell>{clock(r.recordedAt)}</Table.Cell>
						<Table.Cell class="max-w-[32rem] truncate font-mono text-xs" title={r.error}>{r.error}</Table.Cell>
						<Table.Cell class="pe-4 text-end">
							<Button variant="outline" size="sm" disabled={retry.busy || retry.denied} onclick={() => onRetry(r)}>
								<RotateCcwIcon />Retry
							</Button>
						</Table.Cell>
					</Table.Row>
					{#if open === id}
						<Table.Row data-state="selected" class="hover:bg-muted">
							<Table.Cell colspan={6} class="px-4 pt-0 pb-4 whitespace-normal">
								<div class="bg-background flex flex-col gap-4 rounded-lg border p-4">
									<pre class="text-destructive font-mono text-[13px] break-all whitespace-pre-wrap">{r.error}</pre>
									{#if event.error}
										{#if notFound(event.error)}
											<p class="text-muted-foreground">The event cannot be read here: the admin server reads only the stream types AdminStreams names.</p>
										{:else}
											<Failure error={event.error} title="Reading the event failed" />
										{/if}
									{:else if event.value}
										<EventDetail event={event.value} />
									{:else}
										<Skeleton class="h-24" />
									{/if}
								</div>
							</Table.Cell>
						</Table.Row>
					{/if}
				{/each}
			</Table.Body>
		</Table.Root>
	</div>
{/if}
