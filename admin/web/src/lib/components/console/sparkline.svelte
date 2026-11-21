<!-- A series of counts as small bars, for a glance at a trend. -->
<script lang="ts">
	let { values, color, label }: { values: number[]; color: string; label: string } = $props();
	const most = $derived(Math.max(1, ...values));
	const w = 120;
	const h = 28;
	const step = $derived(values.length ? w / values.length : w);
</script>

<svg viewBox="0 0 {w} {h}" class="h-7 w-[120px] shrink-0" role="img" aria-label={label} preserveAspectRatio="none">
	<line x1="0" x2={w} y1={h - 0.5} y2={h - 0.5} class="stroke-border" stroke-width="1" />
	{#each values as v, i (i)}
		{#if v > 0}
			<rect x={i * step + step * 0.1} width={Math.max(step * 0.8, 0.8)} y={h - (v / most) * h} height={(v / most) * h} fill={color} rx="0.5" />
		{/if}
	{/each}
</svg>
