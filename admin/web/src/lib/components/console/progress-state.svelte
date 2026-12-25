<!-- The state of a reactor, as a badge;
with detail, the error it fails with shows when the badge is hovered. -->
<script lang="ts">
	import CircleAlertIcon from '@lucide/svelte/icons/circle-alert';
	import CircleCheckIcon from '@lucide/svelte/icons/circle-check';
	import ClockIcon from '@lucide/svelte/icons/clock';
	import PauseIcon from '@lucide/svelte/icons/pause';
	import RefreshCwIcon from '@lucide/svelte/icons/refresh-cw';
	import SnowflakeIcon from '@lucide/svelte/icons/snowflake';
	import { Badge } from '#lib/components/ui/badge/index.js';
	import * as HoverCard from '#lib/components/ui/hover-card/index.js';
	import { ago, clock } from '#lib/api.js';
	import { live } from '#lib/live.svelte.js';
	import type { Progress } from '#gen/urdr/v1/admin_pb.js';

	let { progress, short = false, detail = false }: { progress: Progress; short?: boolean; detail?: boolean } =
		$props();
	const since = $derived(short || !progress.since ? '' : ` since ${clock(progress.since)}`);
</script>

{#snippet badge()}
	{#if progress.stopped}
		<Badge variant="destructive"><CircleAlertIcon />Stopped{since}</Badge>
	{:else if progress.frozen}
		<Badge variant="outline"><SnowflakeIcon />Handed over</Badge>
	{:else if progress.paused}
		<Badge variant="outline"><PauseIcon />Paused</Badge>
	{:else if progress.error}
		<Badge variant="outline" class="border-warning/50 bg-warning/10 text-foreground">
			<RefreshCwIcon class="text-warning" />Retrying{since}
		</Badge>
	{:else if progress.behind > 0n}
		<Badge variant="outline" class="border-info/40 bg-info/10 text-foreground"><ClockIcon class="text-info" />Behind</Badge>
	{:else}
		<Badge variant="outline" class="border-success/40 bg-success/10 text-foreground">
			<CircleCheckIcon class="text-success" />Caught up
		</Badge>
	{/if}
{/snippet}

{#if detail && progress.error}
	<HoverCard.Root openDelay={150}>
		<HoverCard.Trigger class="cursor-help">{@render badge()}</HoverCard.Trigger>
		<HoverCard.Content class="flex w-[28rem] flex-col gap-2 text-sm">
			<p class="font-medium">
				{progress.stopped ? 'Stopped' : 'Retrying'}
				{#if progress.failing}on event <span class="font-mono">{progress.failing}</span>{/if}
			</p>
			<p class="text-muted-foreground text-xs">Since {clock(progress.since)} ({ago(progress.since, live.now)})</p>
			<pre class="bg-muted max-h-48 overflow-auto rounded-md px-3 py-2 font-mono text-xs whitespace-pre-wrap">{progress.error}</pre>
		</HoverCard.Content>
	</HoverCard.Root>
{:else}
	{@render badge()}
{/if}
