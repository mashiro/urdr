<!-- An event's content and metadata. -->
<script lang="ts">
	import { clock, count, eventCase, served } from '#lib/api.js';
	import { links } from '#lib/links.js';
	import { live } from '#lib/live.svelte.js';
	import CaseBadge from './case-badge.svelte';
	import JsonView from './json-view.svelte';
	import StreamState from './stream-state.svelte';
	import type { AdminEvent } from '#gen/urdr/v1/admin_pb.js';

	let { event, stream = true }: { event: AdminEvent; stream?: boolean } = $props();
	const e = $derived(event.event);
	const m = $derived(e?.metadata);
	// Only the application's admin server folds a stream's events, of the
	// stream types it can read.
	const folds = $derived(
		served.mode === 'embedded' && !!live.app?.streamTypes.some((t) => t.name === e?.streamType && t.readable)
	);
</script>

{#if e}
	<div class="flex flex-wrap gap-6">
		<div class="flex min-w-0 flex-[1_1_320px] flex-col gap-2">
			{#if event.json}
				<JsonView json={event.json} />
				{#if !event.upcast && served.mode === 'standalone'}
					<p class="text-muted-foreground text-xs">As stored: the console reading the database alone reads events with the types the application recorded, and cannot upcast them.</p>
				{/if}
			{:else}
				<p class="bg-muted text-muted-foreground rounded-md px-4 py-3">
					This server cannot show the event as JSON: it has no descriptor for it, or the event has a case or a field
					the union it knows does not have (a newer process stored it).
					<span class="mt-2 block font-mono text-xs break-all">{e.event?.typeUrl} · {count(e.event?.value.length ?? 0)} bytes</span>
				</p>
			{/if}
			{#if folds}
				{#key e.position}<StreamState streamType={e.streamType} streamId={e.streamId} version={e.version} />{/key}
			{/if}
		</div>
		<dl class="grid flex-[1_1_280px] content-start grid-cols-[8rem_minmax(0,1fr)] gap-x-4 gap-y-2">
			{#if stream}
				<dt class="text-muted-foreground">Stream</dt>
				<dd class="font-mono break-all">
					<a class="link" href={links.streams(e.streamType, e.streamId)}>{e.streamType} {e.streamId}</a>
				</dd>
			{/if}
			{#if event.json}
				<dt class="text-muted-foreground">Event</dt>
				<dd><CaseBadge name={eventCase(event.json) ?? ''} streamType={e.streamType} /></dd>
			{/if}
			<dt class="text-muted-foreground">Version</dt>
			<dd class="font-mono">{count(e.version)}</dd>
			<dt class="text-muted-foreground">Position</dt>
			<dd class="font-mono"><a class="link" href={links.event(e.position)}>{count(e.position)}</a></dd>
			<dt class="text-muted-foreground">Recorded</dt>
			<dd>{clock(e.recordedAt)}</dd>
			{#if m?.command}
				<dt class="text-muted-foreground">Command</dt>
				<dd class="font-mono break-all">{m.command}</dd>
			{/if}
			{#if m?.actor}
				<dt class="text-muted-foreground">Actor</dt>
				<dd class="break-all">{m.actor}</dd>
			{/if}
			{#if m?.causedBy}
				<dt class="text-muted-foreground">Caused by</dt>
				<dd class="font-mono"><a class="link" href={links.event(m.causedBy)}>event {count(m.causedBy)}</a></dd>
			{/if}
			{#if m?.runId}
				<dt class="text-muted-foreground">Run id</dt>
				<dd class="font-mono break-all">{m.runId}</dd>
			{/if}
			{#if m?.correlationId}
				<dt class="text-muted-foreground">Correlation</dt>
				<dd class="font-mono break-all">{m.correlationId}</dd>
			{/if}
		</dl>
	</div>
{/if}
