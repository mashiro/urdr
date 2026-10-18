<!-- The state of a request, as a badge. -->
<script lang="ts">
	import BanIcon from '@lucide/svelte/icons/ban';
	import CircleCheckIcon from '@lucide/svelte/icons/circle-check';
	import CircleXIcon from '@lucide/svelte/icons/circle-x';
	import ClockIcon from '@lucide/svelte/icons/clock';
	import LoaderCircleIcon from '@lucide/svelte/icons/loader-circle';
	import { Badge } from '#lib/components/ui/badge/index.js';
	import { RequestState } from '#gen/urdr/v1/admin_pb.js';

	let { state }: { state: RequestState } = $props();
</script>

{#if state === RequestState.PENDING}
	<Badge variant="outline"><ClockIcon class="text-muted-foreground" />Pending</Badge>
{:else if state === RequestState.RUNNING}
	<Badge variant="outline"><LoaderCircleIcon class="text-info animate-spin" />Running</Badge>
{:else if state === RequestState.SUCCEEDED}
	<Badge variant="outline"><CircleCheckIcon class="text-success" />Succeeded</Badge>
{:else if state === RequestState.FAILED}
	<Badge variant="destructive"><CircleXIcon />Failed</Badge>
{:else if state === RequestState.CANCELED}
	<Badge variant="outline"><BanIcon class="text-muted-foreground" />Canceled</Badge>
{:else if state === RequestState.EXPIRED}
	<Badge variant="outline"><BanIcon class="text-warning" />Expired</Badge>
{:else}
	<Badge variant="outline">Unknown</Badge>
{/if}
