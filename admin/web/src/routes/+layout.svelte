<script lang="ts">
	import '../app.css';
	import ChevronRightIcon from '@lucide/svelte/icons/chevron-right';
	import TriangleAlertIcon from '@lucide/svelte/icons/triangle-alert';
	import { untrack, type Snippet } from 'svelte';
	import { page } from '$app/state';
	import * as Alert from '#lib/components/ui/alert/index.js';
	import * as Breadcrumb from '#lib/components/ui/breadcrumb/index.js';
	import { Separator } from '#lib/components/ui/separator/index.js';
	import * as Sidebar from '#lib/components/ui/sidebar/index.js';
	import AppSidebar from '#lib/components/console/app-sidebar.svelte';
	import CommandPalette from '#lib/components/console/command-palette.svelte';
	import Failure from '#lib/components/console/failure.svelte';
	import ThemeToggle from '#lib/components/console/theme-toggle.svelte';
	import { Toaster } from '#lib/components/ui/sonner/index.js';
	import * as Tooltip from '#lib/components/ui/tooltip/index.js';
	import { minor, served } from '#lib/api.js';
	import { links } from '#lib/links.js';
	import { every, live } from '#lib/live.svelte.js';
	import { theme } from '#lib/theme.svelte.js';

	let { children }: { children: Snippet } = $props();

	$effect(() => untrack(() => live.start()));
	$effect(() => untrack(() => theme.start()));

	type Crumb = { label: string; href?: string; mono?: boolean };

	const crumbs = $derived.by((): Crumb[] => {
		const p = page.params;
		if (page.error) return [{ label: page.status === 404 ? 'Not found' : 'Error' }];
		switch (page.route.id) {
			case '/projections':
				return [{ label: 'Projections' }];
			case '/projections/[name]':
				return [{ label: 'Projections', href: links.projections() }, { label: p.name ?? '', mono: true }];
			case '/reactors':
				return [{ label: 'Reactors' }];
			case '/reactors/[name]':
				return [{ label: 'Reactors', href: links.reactors() }, { label: p.name ?? '', mono: true }];
			case '/skipped':
				return [{ label: 'Skipped events' }];
			case '/streams': {
				const q = page.url.searchParams;
				const type = q.get('type');
				const id = q.get('id');
				if (type && id)
					return [
						{ label: 'Streams', href: links.streams() },
						{ label: type, href: links.streamList(type), mono: true },
						{ label: id, mono: true }
					];
				return type ? [{ label: 'Streams', href: links.streams() }, { label: type, mono: true }] : [{ label: 'Streams' }];
			}
			case '/events/[position]':
				return [{ label: 'Streams', href: links.streams() }, { label: `Event ${p.position ?? ''}`, mono: true }];
			case '/requests':
				return [{ label: 'Requests' }];
			case '/scheduled':
				return [{ label: 'Scheduled commands' }];
			case '/live':
				return [{ label: 'Live events' }];
			case '/map':
				return [{ label: 'Application map' }];
			default:
				return [{ label: 'Overview' }];
		}
	});

	const updated = $derived(live.updated ? Math.max(0, Math.round((live.now - live.updated) / 1000)) : undefined);
	const retryIn = $derived(live.retryAt ? Math.max(0, Math.round((live.retryAt - live.now) / 1000)) : undefined);
	const mismatch = $derived.by(() => {
		const recorded = live.app?.version ?? '';
		const mine = minor(served.version);
		const theirs = minor(recorded);
		return served.mode === 'standalone' && mine && theirs && mine !== theirs ? recorded : undefined;
	});
</script>

<Toaster richColors closeButton position="bottom-right" />

<Sidebar.Provider>
	<AppSidebar />
	<Sidebar.Inset>
		<header class="flex h-14 shrink-0 items-center gap-2 border-b px-4">
			<Sidebar.Trigger class="-ms-1" />
			<Separator orientation="vertical" class="me-2 data-[orientation=vertical]:h-4" />
			<Breadcrumb.Root>
				<Breadcrumb.List>
					{#each crumbs as c, i (i)}
						{#if i}<Breadcrumb.Separator><ChevronRightIcon /></Breadcrumb.Separator>{/if}
						<Breadcrumb.Item>
							{#if c.href}
								<Breadcrumb.Link href={c.href} class={c.mono ? 'font-mono' : ''}>{c.label}</Breadcrumb.Link>
							{:else}
								<Breadcrumb.Page class={c.mono ? 'font-mono' : ''}>{c.label}</Breadcrumb.Page>
							{/if}
						</Breadcrumb.Item>
					{/each}
				</Breadcrumb.List>
			</Breadcrumb.Root>
			<div class="ms-auto flex items-center gap-2">
				<Tooltip.Root>
					<Tooltip.Trigger>
						{#snippet child({ props })}
							<span
								{...props}
								class="text-muted-foreground hidden items-center gap-1.5 rounded-full border px-2.5 py-1 text-xs md:inline-flex"
							>
								{#if retryIn !== undefined}
									<span class="bg-destructive size-2 rounded-full"></span>Not reachable · retrying in {retryIn} s
								{:else if updated !== undefined}
									<span class="relative flex size-2">
										<span class="bg-success absolute inline-flex size-full animate-ping rounded-full opacity-50"></span>
										<span class="bg-success relative inline-flex size-2 rounded-full"></span>
									</span>
									Live · updated {updated} s ago
								{:else}
									<span class="bg-muted-foreground size-2 rounded-full"></span>Connecting
								{/if}
							</span>
						{/snippet}
					</Tooltip.Trigger>
					<Tooltip.Content>The status is read again every {every / 1000} s while this tab is visible.</Tooltip.Content>
				</Tooltip.Root>
				<CommandPalette />
				<ThemeToggle />
			</div>
		</header>
		<div class="flex flex-col gap-6 p-6">
			{#if live.error}
				<Failure error={live.error} title="AdminService did not answer" />
			{/if}
			{#if mismatch}
				<Alert.Root>
					<TriangleAlertIcon class="text-warning" />
					<Alert.Title>Another urdr version</Alert.Title>
					<Alert.Description>
						This console is urdr {served.version}; the application last recorded what it registered with {mismatch}.
						Some of it may not show.
					</Alert.Description>
				</Alert.Root>
			{/if}
			{@render children()}
		</div>
	</Sidebar.Inset>
</Sidebar.Provider>
