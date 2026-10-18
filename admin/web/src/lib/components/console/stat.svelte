<!-- A number with what it counts, as a card. -->
<script lang="ts">
	import type { Snippet } from 'svelte';
	import * as Card from '#lib/components/ui/card/index.js';
	import { cn } from '#lib/utils.js';

	let { label, note, bad = false, children }: { label: string; note?: string; bad?: boolean; children: Snippet } =
		$props();
</script>

<Card.Root class="gap-1.5 py-5">
	<Card.Header><Card.Description>{label}</Card.Description></Card.Header>
	<Card.Content>
		<div class={cn('text-3xl font-semibold tabular-nums', bad && 'text-destructive')}>{@render children()}</div>
		{#if note}<div class="text-muted-foreground mt-0.5 truncate text-xs">{note}</div>{/if}
	</Card.Content>
</Card.Root>
