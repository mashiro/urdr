<!-- The events stored lately, by stream type, as stacked bars over time. -->
<script lang="ts">
	import { BarChart } from 'layerchart';
	import * as Chart from '#lib/components/ui/chart/index.js';
	import { activity, windows } from '#lib/activity.svelte.js';
	import { count } from '#lib/api.js';
	import { streamColor } from '#lib/look.js';

	let { types, class: className = 'h-56 w-full' }: { types: string[]; class?: string } = $props();

	const config = $derived(
		Object.fromEntries(types.map((t) => [t, { label: t, color: streamColor(types, t) }])) satisfies Chart.ChartConfig
	);
	const series = $derived(types.map((t) => ({ key: t, label: t, color: streamColor(types, t) })));
	// Every bucket has a value for each stream type, so that a stack has no gap.
	const data = $derived(
		activity.buckets.map((b) => Object.fromEntries([['start', b.start], ...types.map((t) => [t, (b[t] as number) ?? 0])]))
	);
	const long = $derived(windows[activity.window].ms > 3_600_000);
	const time = (d: Date) =>
		d.toLocaleTimeString('en-GB', { hour: '2-digit', minute: '2-digit' }) +
		(long && d.toDateString() !== new Date().toDateString() ? ` ${d.toLocaleDateString('en-GB', { day: 'numeric', month: 'short' })}` : '');
	// About six labels along the time axis.
	const every = $derived(Math.max(1, Math.round(data.length / 6)));
</script>

<Chart.Container {config} class={className}>
	<BarChart
		{data}
		x="start"
		{series}
		seriesLayout="stack"
		bandPadding={0.15}
		props={{
			xAxis: {
				format: (d: Date) => time(d),
				ticks: (scale) => (scale.domain() as Date[]).filter((_, i) => i % every === 0)
			},
			yAxis: { format: (v: number) => count(v) },
			bars: { stroke: 'none', rounded: 'none' }
		}}
	>
		{#snippet tooltip()}
			<Chart.Tooltip labelFormatter={(d: Date) => time(d)} indicator="dot" />
		{/snippet}
	</BarChart>
</Chart.Container>
