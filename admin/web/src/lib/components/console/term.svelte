<!-- A word the console uses, explained in a card when hovered or focused. -->
<script lang="ts">
	import CircleHelpIcon from '@lucide/svelte/icons/circle-help';
	import type { Snippet } from 'svelte';
	import * as HoverCard from '#lib/components/ui/hover-card/index.js';
	import { glossary, type Term } from '#lib/glossary.js';
	import { cn } from '#lib/utils.js';

	let { term, class: className, children }: { term: Term; class?: string; children: Snippet } = $props();
</script>

<HoverCard.Root openDelay={250} closeDelay={100}>
	<HoverCard.Trigger
		tabindex={0}
		class={cn('inline-flex cursor-help items-center gap-1 outline-none focus-visible:underline', className)}
	>
		{@render children()}
		<CircleHelpIcon class="text-muted-foreground size-3.5 shrink-0" aria-hidden="true" />
	</HoverCard.Trigger>
	<HoverCard.Content class="w-80 text-sm leading-relaxed font-normal whitespace-normal">
		{glossary[term]}
	</HoverCard.Content>
</HoverCard.Root>
