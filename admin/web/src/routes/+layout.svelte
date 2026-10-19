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
	import Failure from '#lib/components/console/failure.svelte';
	import { minor, served } from '#lib/api.js';
	import { links } from '#lib/links.js';
	import { every, live } from '#lib/live.svelte.js';

	let { children }: { children: Snippet } = $props();

	$effect(() => untrack(() => live.start()));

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
			<span class="text-muted-foreground ms-auto hidden text-xs sm:inline">
				{#if retryIn !== undefined}
					Not reachable · retrying in {retryIn} s
				{:else if updated !== undefined}
					Updated {updated} s ago · refreshes every {every / 1000} s
				{/if}
			</span>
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
