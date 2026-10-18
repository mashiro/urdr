<!-- A page's title, with what the page shows. -->
<script lang="ts">
	import type { Snippet } from 'svelte';

	let { title, lead, children }: { title: string; lead?: string; children?: Snippet } = $props();
</script>

<div class="flex flex-wrap items-start justify-between gap-4">
	<div>
		<h1 class="text-2xl font-semibold tracking-tight">{title}</h1>
		{#if lead}<p class="text-muted-foreground mt-1">{lead}</p>{/if}
	</div>
	{@render children?.()}
</div>
