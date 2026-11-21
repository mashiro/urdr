<!-- The cases stored most in the activity's window, as bars. -->
<script lang="ts">
	import { activity } from '#lib/activity.svelte.js';
	import { count } from '#lib/api.js';
	import { links } from '#lib/links.js';
	import { readable } from '#lib/live.svelte.js';
	import { cn } from '#lib/utils.js';
	import { streamColor } from '#lib/look.js';
	import CaseBadge from './case-badge.svelte';

	let { types, limit = 8 }: { types: string[]; limit?: number } = $props();
	const rows = $derived(activity.byCase.slice(0, limit));
	const most = $derived(rows[0]?.count ?? 1);
</script>

{#if rows.length}
	<ul class="flex flex-col gap-3">
		{#each rows as r (`${r.streamType}/${r.event}`)}
			<li class="flex flex-col gap-1">
				<div class="flex items-center justify-between gap-2 text-sm">
					<span class="flex min-w-0 items-center gap-2">
						<CaseBadge name={r.event} streamType={r.streamType} />
						<a
							class={cn('text-muted-foreground truncate font-mono text-xs', readable(r.streamType) && 'link')}
							href={readable(r.streamType) ? links.streamList(r.streamType) : undefined}
						>{r.streamType}</a>
					</span>
					<span class="font-mono tabular-nums">{count(r.count)}</span>
				</div>
				<div class="bg-muted h-1.5 overflow-hidden rounded-full">
					<div class="h-full rounded-full" style="width: {(r.count / most) * 100}%; background: {streamColor(types, r.streamType)}"></div>
				</div>
			</li>
		{/each}
	</ul>
{:else}
	<p class="text-muted-foreground py-6 text-center text-sm">No event was stored in this window.</p>
{/if}
