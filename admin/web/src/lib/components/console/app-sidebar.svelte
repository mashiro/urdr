<!-- The console's navigation. -->
<script lang="ts">
	import ActivityIcon from '@lucide/svelte/icons/activity';
	import CalendarClockIcon from '@lucide/svelte/icons/calendar-clock';
	import InboxIcon from '@lucide/svelte/icons/inbox';
	import LayersIcon from '@lucide/svelte/icons/layers';
	import LayoutDashboardIcon from '@lucide/svelte/icons/layout-dashboard';
	import ListIcon from '@lucide/svelte/icons/list';
	import SkipForwardIcon from '@lucide/svelte/icons/skip-forward';
	import ZapIcon from '@lucide/svelte/icons/zap';
	import type { Component } from 'svelte';
	import { page } from '$app/state';
	import * as Sidebar from '#lib/components/ui/sidebar/index.js';
	import { count, served } from '#lib/api.js';
	import { links } from '#lib/links.js';
	import { live } from '#lib/live.svelte.js';
	import { cn } from '#lib/utils.js';
	import TokenSheet from './token-sheet.svelte';

	type Item = { label: string; icon: Component; href: string; route: string; badge?: number; bad?: boolean };

	const items = $derived.by((): Item[] => {
		const s = live.status;
		const projections = s?.projections ?? [];
		const reactors = s?.reactors ?? [];
		const skipped = [...projections, ...reactors].reduce((n, p) => n + p.skipped, 0);
		const readable = live.app?.streamTypes.some((t) => t.readable) ?? false;
		const all: (Item | false)[] = [
			{ label: 'Overview', icon: LayoutDashboardIcon, href: links.overview(), route: '/' },
			{
				label: 'Projections',
				icon: LayersIcon,
				href: links.projections(),
				route: '/projections',
				badge: projections.filter((p) => p.stopped || p.error).length,
				bad: projections.some((p) => p.stopped)
			},
			{
				label: 'Reactors',
				icon: ZapIcon,
				href: links.reactors(),
				route: '/reactors',
				badge: reactors.filter((p) => p.error).length
			},
			{ label: 'Skipped events', icon: SkipForwardIcon, href: links.skipped(), route: '/skipped', badge: skipped },
			{
				label: 'Scheduled',
				icon: CalendarClockIcon,
				href: links.scheduled(),
				route: '/scheduled',
				badge: s?.overdue ?? 0
			},
			readable && { label: 'Streams', icon: ListIcon, href: links.streams(), route: '/streams' },
			readable && { label: 'Live events', icon: ActivityIcon, href: links.live(), route: '/live' },
			{ label: 'Requests', icon: InboxIcon, href: links.requests(), route: '/requests', badge: live.active.length }
		];
		return all.filter((i) => i !== false);
	});

	const active = (route: string) => {
		const id = page.route.id ?? '';
		if (route === '/') return id === '/';
		return id === route || id.startsWith(`${route}/`) || (route === '/streams' && id.startsWith('/events'));
	};
</script>

<Sidebar.Root variant="inset">
	<Sidebar.Header>
		<div class="flex items-center gap-2 p-2">
			<span class="bg-primary text-primary-foreground grid size-8 place-items-center rounded-lg font-semibold">u</span>
			<span class="flex flex-col leading-tight">
				<span class="font-semibold">urdr console</span>
				<span class="text-muted-foreground text-xs">{served.mode === 'standalone' ? 'urdr admin' : 'admin server'}</span>
			</span>
		</div>
	</Sidebar.Header>
	<Sidebar.Content>
		<Sidebar.Group>
			<Sidebar.GroupLabel>Operate</Sidebar.GroupLabel>
			<Sidebar.Menu>
				{#each items as item (item.label)}
					<Sidebar.MenuItem>
						<Sidebar.MenuButton isActive={active(item.route)}>
							{#snippet child({ props })}
								<a href={item.href} {...props} aria-current={active(item.route) ? 'page' : undefined}>
									<item.icon />
									<span>{item.label}</span>
								</a>
							{/snippet}
						</Sidebar.MenuButton>
						{#if item.badge}
							<Sidebar.MenuBadge class={cn('tabular-nums', item.bad && 'text-destructive')}>
								{count(item.badge)}
							</Sidebar.MenuBadge>
						{/if}
					</Sidebar.MenuItem>
				{/each}
			</Sidebar.Menu>
		</Sidebar.Group>
	</Sidebar.Content>
	<Sidebar.Footer>
		<Sidebar.Menu>
			{#if served.mode !== 'standalone'}
				<Sidebar.MenuItem><TokenSheet /></Sidebar.MenuItem>
			{/if}
		</Sidebar.Menu>
		<div class="text-muted-foreground px-2 pb-1 text-xs">
			urdr <span class="font-mono">{served.version || 'unknown version'}</span>
		</div>
	</Sidebar.Footer>
</Sidebar.Root>
