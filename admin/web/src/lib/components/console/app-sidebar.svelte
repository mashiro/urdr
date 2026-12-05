<!-- The console's navigation, in groups, with what needs attention counted
beside each page. -->
<script lang="ts">
	import { page } from '$app/state';
	import * as Sidebar from '#lib/components/ui/sidebar/index.js';
	import * as Tooltip from '#lib/components/ui/tooltip/index.js';
	import { count, served } from '#lib/api.js';
	import { healthOf, live } from '#lib/live.svelte.js';
	import { groups } from '#lib/nav.js';
	import { cn } from '#lib/utils.js';
	import TokenSheet from './token-sheet.svelte';

	type Badge = { n: number; tone: 'bad' | 'warn' | 'plain' };

	const badges = $derived.by((): Record<string, Badge | undefined> => {
		const s = live.status;
		const projections = s?.projections ?? [];
		const reactors = s?.reactors ?? [];
		const skipped = [...projections, ...reactors].reduce((n, p) => n + p.skipped, 0);
		const failing = projections.filter((p) => p.stopped || p.error).length;
		return {
			'/projections': failing ? { n: failing, tone: projections.some((p) => p.stopped) ? 'bad' : 'warn' } : undefined,
			'/reactors': reactors.some((p) => p.error) ? { n: reactors.filter((p) => p.error).length, tone: 'warn' } : undefined,
			'/skipped': skipped ? { n: skipped, tone: 'plain' } : undefined,
			'/scheduled': s?.overdue ? { n: s.overdue, tone: 'warn' } : undefined,
			'/requests': live.active.length ? { n: live.active.length, tone: 'plain' } : undefined
		};
	});
	const readable = $derived(live.app?.streamTypes.some((t) => t.readable) ?? false);
	const health = $derived(live.error ? 'down' : healthOf(live.status));
	const healthText = {
		ok: 'Everything runs',
		warn: 'Something retries or is overdue',
		bad: 'A projection stopped',
		unknown: 'Reading the status',
		down: 'AdminService does not answer'
	};

	const active = (route: string) => {
		const id = page.route.id ?? '';
		if (route === '/') return id === '/';
		return id === route || id.startsWith(`${route}/`) || (route === '/streams' && id.startsWith('/events'));
	};
</script>

<Sidebar.Root variant="inset">
	<Sidebar.Header>
		<a href={groups[0].pages[0].href()} class="flex items-center gap-2 p-2">
			<span class="bg-primary text-primary-foreground grid size-8 place-items-center rounded-lg font-semibold">u</span>
			<span class="flex min-w-0 flex-col leading-tight">
				<span class="font-semibold">urdr console</span>
				<span class="text-muted-foreground text-xs">{served.mode === 'standalone' ? 'from the database' : 'admin server'}</span>
			</span>
			<Tooltip.Root>
				<Tooltip.Trigger class="ms-auto">
					{#snippet child({ props })}
						<span {...props} class="relative ms-auto flex size-2.5" aria-label={healthText[health]} role="img">
							{#if health === 'bad' || health === 'down'}
								<span class="bg-destructive absolute inline-flex size-full animate-ping rounded-full opacity-60"></span>
							{/if}
							<span
								class={cn(
									'relative inline-flex size-2.5 rounded-full',
									health === 'ok' && 'bg-success',
									health === 'warn' && 'bg-warning',
									(health === 'bad' || health === 'down') && 'bg-destructive',
									health === 'unknown' && 'bg-muted-foreground'
								)}
							></span>
						</span>
					{/snippet}
				</Tooltip.Trigger>
				<Tooltip.Content side="right">{healthText[health]}</Tooltip.Content>
			</Tooltip.Root>
		</a>
	</Sidebar.Header>
	<Sidebar.Content>
		{#each groups as g (g.label)}
			{@const pages = g.pages.filter((p) => readable || !p.readable)}
			{#if pages.length}
				<Sidebar.Group>
					<Sidebar.GroupLabel>{g.label}</Sidebar.GroupLabel>
					<Sidebar.Menu>
						{#each pages as item (item.label)}
							{@const badge = badges[item.route]}
							<Sidebar.MenuItem>
								<Sidebar.MenuButton isActive={active(item.route)} tooltipContent={item.label}>
									{#snippet child({ props })}
										<a href={item.href()} {...props} aria-current={active(item.route) ? 'page' : undefined}>
											<item.icon />
											<span>{item.label}</span>
										</a>
									{/snippet}
								</Sidebar.MenuButton>
								{#if badge}
									<Sidebar.MenuBadge
										class={cn(
											'rounded-full px-1.5 tabular-nums',
											badge.tone === 'bad' && 'bg-destructive text-white peer-hover/menu-button:text-white peer-data-[active=true]/menu-button:text-white',
											badge.tone === 'warn' && 'bg-warning text-black peer-hover/menu-button:text-black peer-data-[active=true]/menu-button:text-black',
											badge.tone === 'plain' && 'bg-sidebar-accent'
										)}
									>
										{count(badge.n)}
									</Sidebar.MenuBadge>
								{/if}
							</Sidebar.MenuItem>
						{/each}
					</Sidebar.Menu>
				</Sidebar.Group>
			{/if}
		{/each}
	</Sidebar.Content>
	<Sidebar.Footer>
		<Sidebar.Menu>
			{#if served.mode !== 'standalone'}
				<Sidebar.MenuItem><TokenSheet /></Sidebar.MenuItem>
			{/if}
		</Sidebar.Menu>
		<div class="text-muted-foreground truncate px-2 pb-1 text-xs" title={served.version}>
			urdr <span class="font-mono">{served.version || 'unknown version'}</span>
		</div>
	</Sidebar.Footer>
</Sidebar.Root>
