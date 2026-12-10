<script lang="ts">
	import { page } from '$app/state';
	import Empty from '#lib/components/console/empty.svelte';
	import EventDetail from '#lib/components/console/event-detail.svelte';
	import Failure from '#lib/components/console/failure.svelte';
	import * as Card from '#lib/components/ui/card/index.js';
	import { Skeleton } from '#lib/components/ui/skeleton/index.js';
	import { admin, notFound, parseEventKey } from '#lib/api.js';
	import { auth } from '#lib/auth.svelte.js';
	import { Query } from '#lib/query.svelte.js';
	import type { AdminEvent } from '#gen/urdr/v1/admin_pb.js';

	const eventKey = $derived(parseEventKey(page.params.key ?? ''));
	const event = new Query<AdminEvent | undefined>();
	$effect(() => {
		void auth.changes;
		const k = eventKey;
		if (k !== undefined) void event.run(async () => (await admin.getEvent({ eventKey: k })).event, k);
	});
</script>

{#if eventKey === undefined}
	<Empty>That is not an event key (expected &lt;shard&gt;:&lt;seq&gt;, such as 17:40291).</Empty>
{:else}
	<h1 class="text-2xl font-semibold tracking-tight">Event <span class="font-mono">{eventKey}</span></h1>
	{#if event.error}
		{#if notFound(event.error)}
			<Empty>No event that can be read here has key <span class="font-mono">{eventKey}</span>.</Empty>
		{:else}
			<Failure error={event.error} title="Reading the event failed" />
		{/if}
	{:else if event.value?.event}
		<Card.Root>
			<Card.Content><EventDetail event={event.value} /></Card.Content>
		</Card.Root>
	{:else}
		<Skeleton class="h-40 rounded-xl" />
	{/if}
{/if}
