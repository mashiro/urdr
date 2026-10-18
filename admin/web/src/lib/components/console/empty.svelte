<!-- What a table shows when it has no rows. -->
<script lang="ts">
	import type { Snippet } from 'svelte';

	let { children }: { children: Snippet } = $props();
</script>

<div class="text-muted-foreground rounded-lg border border-dashed px-4 py-8 text-center">{@render children()}</div>
