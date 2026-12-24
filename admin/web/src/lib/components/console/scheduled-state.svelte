<script lang="ts">
	import { Badge } from '#lib/components/ui/badge/index.js';
	import { ago, clock, count } from '#lib/api.js';
	import { live } from '#lib/live.svelte.js';
	import type { ScheduledCommand } from '#gen/urdr/v1/admin_pb.js';

	let { command }: { command: ScheduledCommand } = $props();
</script>

{#if command.held}
	<Badge variant="outline" class="text-warning">Held</Badge>
	<span class="text-muted-foreground ms-1 text-xs">
		from before a restore, {command.firing ? 'may have run' : 'does not run'}
	</span>
{:else if command.attempts > 0}
	<Badge variant="outline" class="text-warning">Failed {count(command.attempts)}×</Badge>
	<span class="text-muted-foreground ms-1 text-xs">next {clock(command.nextAt)}</span>
{:else if command.firing}
	<Badge variant="outline">Firing</Badge>
{:else if command.dueAt && Number(command.dueAt.seconds) * 1000 <= live.now}
	<Badge variant="outline" class="text-warning">Overdue</Badge>
	<span class="text-muted-foreground ms-1 text-xs">{ago(command.dueAt, live.now)}</span>
{:else}
	<span class="text-muted-foreground">Waiting</span>
{/if}
