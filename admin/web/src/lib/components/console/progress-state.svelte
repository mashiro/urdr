<!-- The state of a background projection or reactor partition, as a badge. -->
<script lang="ts">
	import CircleAlertIcon from '@lucide/svelte/icons/circle-alert';
	import CircleCheckIcon from '@lucide/svelte/icons/circle-check';
	import ClockIcon from '@lucide/svelte/icons/clock';
	import RefreshCwIcon from '@lucide/svelte/icons/refresh-cw';
	import { Badge } from '#lib/components/ui/badge/index.js';
	import { clock } from '#lib/api.js';
	import type { Progress } from '#gen/urdr/v1/admin_pb.js';

	let { progress, short = false }: { progress: Progress; short?: boolean } = $props();
	const since = $derived(short || !progress.since ? '' : ` since ${clock(progress.since)}`);
</script>

{#if progress.stopped}
	<Badge variant="destructive"><CircleAlertIcon />Stopped{since}</Badge>
{:else if progress.error}
	<Badge variant="outline"><RefreshCwIcon class="text-warning" />Retrying{since}</Badge>
{:else if progress.behind > 0n}
	<Badge variant="outline"><ClockIcon class="text-info" />Behind</Badge>
{:else}
	<Badge variant="outline"><CircleCheckIcon class="text-success" />Caught up</Badge>
{/if}
