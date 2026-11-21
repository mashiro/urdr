// nav lists the console's pages, in the groups the sidebar and the command
// palette show them in.
import ActivityIcon from '@lucide/svelte/icons/activity';
import CalendarClockIcon from '@lucide/svelte/icons/calendar-clock';
import InboxIcon from '@lucide/svelte/icons/inbox';
import LayersIcon from '@lucide/svelte/icons/layers';
import LayoutDashboardIcon from '@lucide/svelte/icons/layout-dashboard';
import ListIcon from '@lucide/svelte/icons/list';
import NetworkIcon from '@lucide/svelte/icons/network';
import SkipForwardIcon from '@lucide/svelte/icons/skip-forward';
import ZapIcon from '@lucide/svelte/icons/zap';
import type { Component } from 'svelte';
import { links } from './links.js';

export type Page = {
	label: string;
	icon: Component;
	href: () => string;
	// route is the SvelteKit route the page and the pages under it have.
	route: string;
	// readable pages read events, so they show only when a stream type's
	// events can be read.
	readable?: boolean;
	// what the page shows, for the command palette.
	about: string;
};

export const groups: { label: string; pages: Page[] }[] = [
	{
		label: 'Monitor',
		pages: [
			{ label: 'Overview', icon: LayoutDashboardIcon, href: links.overview, route: '/', about: 'Health, activity and progress' },
			{ label: 'Live events', icon: ActivityIcon, href: () => links.live(), route: '/live', readable: true, about: 'Events as they are stored' },
			{ label: 'Application map', icon: NetworkIcon, href: links.map, route: '/map', about: 'Commands, streams, projections and reactors' }
		]
	},
	{
		label: 'Background work',
		pages: [
			{ label: 'Projections', icon: LayersIcon, href: links.projections, route: '/projections', about: 'Read models built from the events' },
			{ label: 'Reactors', icon: ZapIcon, href: links.reactors, route: '/reactors', about: 'What reacts to the events' },
			{ label: 'Skipped events', icon: SkipForwardIcon, href: () => links.skipped(), route: '/skipped', about: 'Events given up on' },
			{ label: 'Scheduled', icon: CalendarClockIcon, href: () => links.scheduled(), route: '/scheduled', about: 'Commands to run later' }
		]
	},
	{
		label: 'Data',
		pages: [
			{ label: 'Streams', icon: ListIcon, href: () => links.streams(), route: '/streams', readable: true, about: 'The streams and their events' }
		]
	},
	{
		label: 'Operations',
		pages: [{ label: 'Requests', icon: InboxIcon, href: () => links.requests(), route: '/requests', about: 'Rebuilds, retries, resumes and skips' }]
	}
];
