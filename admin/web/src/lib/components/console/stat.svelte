<!-- A number with what it counts, as a card, tinted by what it says. -->
<script lang="ts">
	import type { Component, Snippet } from 'svelte';
	import * as Card from '#lib/components/ui/card/index.js';
	import { cn } from '#lib/utils.js';

	type Tone = 'default' | 'bad' | 'warn' | 'ok';
	let {
		label,
		note,
		icon: Icon,
		tone = 'default',
		bad = false,
		children,
		help
	}: { label: string; note?: string; icon?: Component; tone?: Tone; bad?: boolean; children: Snippet; help?: Snippet } =
		$props();
	const t = $derived(bad ? 'bad' : tone);
</script>

<Card.Root
	class={cn(
		'gap-1.5 py-5',
		t === 'bad' && 'border-destructive/40 bg-destructive/5',
		t === 'warn' && 'border-warning/50 bg-warning/5'
	)}
>
	<Card.Header class="flex items-center justify-between gap-2">
		<Card.Description class="flex items-center gap-1">{#if help}{@render help()}{:else}{label}{/if}</Card.Description>
		{#if Icon}
			<span
				class={cn(
					'grid size-8 shrink-0 place-items-center rounded-lg',
					t === 'bad' && 'bg-destructive/10 text-destructive',
					t === 'warn' && 'bg-warning/15 text-warning',
					t === 'ok' && 'bg-success/10 text-success',
					t === 'default' && 'bg-muted text-muted-foreground'
				)}
			>
				<Icon class="size-4" />
			</span>
		{/if}
	</Card.Header>
	<Card.Content>
		<div class={cn('text-3xl font-semibold tabular-nums', t === 'bad' && 'text-destructive')}>{@render children()}</div>
		{#if note}<div class="text-muted-foreground mt-0.5 truncate text-xs">{note}</div>{/if}
	</Card.Content>
</Card.Root>
