<!-- What a reactor has not resolved, also behind the position that it has
passed. It shows only what there is. -->
<script lang="ts">
	import type { Timestamp } from '@bufbuild/protobuf/wkt';
	import { ago, count } from '#lib/api.js';
	import type { Term as Word } from '#lib/glossary.js';
	import { links } from '#lib/links.js';
	import { live } from '#lib/live.svelte.js';
	import type { Progress } from '#gen/urdr/v1/admin_pb.js';
	import Section from './section.svelte';
	import Term from './term.svelte';

	let { progress: p }: { progress: Progress } = $props();

	type Row = { label: string; term?: Word; value: string; href?: string; since?: Timestamp; what?: string };
	const all = $derived<(Row | '' | 0 | 0n | undefined)[]>([
		p.oldest && { label: 'Oldest unresolved event', term: 'oldest', value: p.oldest, href: links.event(p.oldest), since: p.oldestAt, what: 'stored' },
		p.fullShards && { label: 'Shards with full parking', term: 'fullShards', value: count(p.fullShards), since: p.fullSince, what: 'the first since' },
		p.waiting && { label: 'Events waiting for a later release', value: count(p.waiting), since: p.waitingSince, what: 'the first since' },
		p.unknownSends && { label: 'Sends without a decision', term: 'unknownSends', value: count(p.unknownSends), since: p.unknownSince, what: 'the first began' },
		p.operatorSkips && { label: 'Skipped by operators', term: 'operatorSkips', value: count(p.operatorSkips), href: links.requests(p.name) }
	]);
	const rows = $derived(all.filter((r): r is Row => Boolean(r)));
</script>

{#if rows.length}
	<Section title="Not resolved">
		<dl class="grid grid-cols-[max-content_1fr] gap-x-6 gap-y-2 text-sm">
			{#each rows as r (r.label)}
				<dt class="text-muted-foreground">
					{#if r.term}<Term term={r.term}>{r.label}</Term>{:else}{r.label}{/if}
				</dt>
				<dd class="min-w-0 break-all">
					{#if r.href}<a class="link font-mono" href={r.href}>{r.value}</a>{:else}<span class="font-mono tabular-nums">{r.value}</span>{/if}
					{#if r.since}<span class="text-muted-foreground"> · {r.what} {ago(r.since, live.now)}</span>{/if}
				</dd>
			{/each}
		</dl>
	</Section>
{/if}
