<!-- Picks the activity's window. -->
<script lang="ts">
	import * as ToggleGroup from '#lib/components/ui/toggle-group/index.js';
	import { activity, windows, type Window } from '#lib/activity.svelte.js';

	const short: Record<Window, string> = { '1h': '1 h', '6h': '6 h', '24h': '24 h' };
</script>

<ToggleGroup.Root
	type="single"
	variant="outline"
	size="sm"
	bind:value={
		() => activity.window,
		// Clicking the window shown would leave none picked: keep it.
		(v) => {
			if (v) activity.setWindow(v as Window);
		}
	}
	aria-label="Window"
>
	{#each Object.keys(windows) as Window[] as w (w)}
		<ToggleGroup.Item value={w} aria-label={windows[w].label} class="px-3">{short[w]}</ToggleGroup.Item>
	{/each}
</ToggleGroup.Root>
