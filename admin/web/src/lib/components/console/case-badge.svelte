<!-- An event union's case, in the color its name hashes to. -->
<script lang="ts">
	import { caseHue, caseName } from '#lib/look.js';
	import { cn } from '#lib/utils.js';

	let { name, streamType, class: className }: { name: string; streamType?: string; class?: string } = $props();
</script>

<span
	class={cn('case-chip inline-flex h-5 shrink-0 items-center rounded-md border px-1.5 font-mono text-xs font-medium whitespace-nowrap', className)}
	style="--h: {caseHue(streamType, name)}">{caseName(streamType, name)}</span
>
