<!-- Finds a page, a projection, a reactor, a stream type or an event by its
key, opened with Ctrl+K (⌘K) or the header's search button. -->
<script lang="ts">
	import ArrowRightIcon from '@lucide/svelte/icons/arrow-right';
	import HashIcon from '@lucide/svelte/icons/hash';
	import LayersIcon from '@lucide/svelte/icons/layers';
	import ListIcon from '@lucide/svelte/icons/list';
	import SearchIcon from '@lucide/svelte/icons/search';
	import ZapIcon from '@lucide/svelte/icons/zap';
	import { goto } from '$app/navigation';
	import { Button } from '#lib/components/ui/button/index.js';
	import * as Command from '#lib/components/ui/command/index.js';
	import { Kbd } from '#lib/components/ui/kbd/index.js';
	import { parseEventKey } from '#lib/api.js';
	import { links } from '#lib/links.js';
	import { live } from '#lib/live.svelte.js';
	import { groups } from '#lib/nav.js';

	let open = $state(false);
	let search = $state('');
	const mac = typeof navigator !== 'undefined' && /Mac|iPhone|iPad/.test(navigator.platform);
	const readable = $derived(live.app?.streamTypes.some((t) => t.readable) ?? false);
	const eventKey = $derived(parseEventKey(search.trim().replace(/^#/, '')));

	function onkeydown(e: KeyboardEvent) {
		if (e.key?.toLowerCase() === 'k' && (e.metaKey || e.ctrlKey)) {
			e.preventDefault();
			open = !open;
		}
	}

	function go(href: string) {
		open = false;
		search = '';
		void goto(href);
	}
</script>

<svelte:document {onkeydown} />

<Button
	variant="outline"
	size="sm"
	class="text-muted-foreground w-9 justify-start px-2 sm:w-56"
	onclick={() => (open = true)}
	aria-label="Search"
>
	<SearchIcon />
	<span class="hidden sm:inline">Search…</span>
	<Kbd class="ms-auto hidden sm:inline-flex">{mac ? '⌘' : 'Ctrl'} K</Kbd>
</Button>

<Command.Dialog bind:open title="Search the console" description="Go to a page, a projection, a reactor, a stream type or an event">
	<Command.Input placeholder="Search pages, projections, reactors, stream types, or type an event key (e.g. 0:1)…" bind:value={search} />
	<Command.List>
		<Command.Empty>Nothing matches.</Command.Empty>
		{#if eventKey !== undefined && readable}
			<Command.Group heading="Event">
				<Command.Item value="event {search}" onSelect={() => go(links.event(eventKey))}>
					<HashIcon />Event <span class="font-mono">{eventKey}</span>
				</Command.Item>
			</Command.Group>
		{/if}
		{#each groups as g (g.label)}
			<Command.Group heading={g.label}>
				{#each g.pages.filter((p) => readable || !p.readable) as p (p.label)}
					<Command.Item value="{p.label} {p.about}" onSelect={() => go(p.href())}>
						<p.icon />{p.label}<span class="text-muted-foreground ms-auto text-xs">{p.about}</span>
					</Command.Item>
				{/each}
			</Command.Group>
		{/each}
		{#if live.app?.projections.length}
			<Command.Group heading="Projections">
				{#each live.app.projections as p (p.name)}
					<Command.Item value="projection {p.name}" onSelect={() => go(links.projection(p.name))}>
						<LayersIcon /><span class="font-mono">{p.name}</span>
						<span class="text-muted-foreground ms-auto text-xs">{p.background ? 'background' : 'inline'}</span>
					</Command.Item>
				{/each}
			</Command.Group>
		{/if}
		{#if live.app?.reactors.length}
			<Command.Group heading="Reactors">
				{#each live.app.reactors as r (r.name)}
					<Command.Item value="reactor {r.name}" onSelect={() => go(links.reactor(r.name))}>
						<ZapIcon /><span class="font-mono">{r.name}</span>
					</Command.Item>
				{/each}
			</Command.Group>
		{/if}
		{#if readable}
			<Command.Group heading="Stream types">
				{#each live.app?.streamTypes.filter((t) => t.readable) ?? [] as t (t.name)}
					<Command.Item value="stream {t.name}" onSelect={() => go(links.streamList(t.name))}>
						<ListIcon /><span class="font-mono">{t.name}</span>
						<span class="text-muted-foreground ms-auto flex items-center gap-1 text-xs">its streams<ArrowRightIcon class="size-3" /></span>
					</Command.Item>
				{/each}
			</Command.Group>
		{/if}
	</Command.List>
</Command.Dialog>
