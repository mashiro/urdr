<script lang="ts">
	import { page } from '$app/state';
	import Empty from '#lib/components/console/empty.svelte';
	import EventDetail from '#lib/components/console/event-detail.svelte';
	import Failure from '#lib/components/console/failure.svelte';
	import * as Card from '#lib/components/ui/card/index.js';
	import { Skeleton } from '#lib/components/ui/skeleton/index.js';
	import { admin, count, notFound } from '#lib/api.js';
	import { auth } from '#lib/auth.svelte.js';
	import { Query } from '#lib/query.svelte.js';
	import type { AdminEvent } from '#gen/urdr/v1/admin_pb.js';

	const position = $derived(/^\d+$/.test(page.params.position ?? '') ? BigInt(page.params.position ?? '') : undefined);
	const event = new Query<AdminEvent | undefined>();
	$effect(() => {
		void auth.changes;
		const p = position;
		if (p !== undefined) void event.run(async () => (await admin.getEvent({ position: p })).event, p);
	});
</script>

{#if position === undefined}
	<Empty>That is not a position.</Empty>
{:else}
	<h1 class="text-2xl font-semibold tracking-tight">Event {count(position)}</h1>
	{#if event.error}
		{#if notFound(event.error)}
			<Empty>No event that can be read here is at position {count(position)}.</Empty>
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
