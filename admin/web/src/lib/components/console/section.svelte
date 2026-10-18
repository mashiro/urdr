<!-- A titled part of a page. -->
<script lang="ts">
	import type { Snippet } from 'svelte';

	let { title, children }: { title: string; children: Snippet } = $props();
</script>

<section class="flex flex-col gap-3">
	<h2 class="text-base font-semibold">{title}</h2>
	{@render children()}
</section>
