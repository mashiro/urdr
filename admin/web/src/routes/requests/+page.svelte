<script lang="ts">
	import { untrack } from 'svelte';
	import { page } from '$app/state';
	import Empty from '#lib/components/console/empty.svelte';
	import Failure from '#lib/components/console/failure.svelte';
	import PageHeader from '#lib/components/console/page-header.svelte';
	import RequestTable from '#lib/components/console/request-table.svelte';
	import { Button } from '#lib/components/ui/button/index.js';
	import { Skeleton } from '#lib/components/ui/skeleton/index.js';
	import { admin } from '#lib/api.js';
	import { hashQuery, links } from '#lib/links.js';
	import { live } from '#lib/live.svelte.js';
	import type { Request } from '#gen/urdr/v1/admin_pb.js';

	const pageSize = 50;
	const name = $derived(hashQuery(page.url).get('name') ?? '');

	let requests = $state.raw<Request[]>([]);
	let error = $state.raw<unknown>();
	let loaded = $state(false);
	let loading = $state(false);
	let more = $state(false);
	let run = 0;

	// load reads the newest requests again, as many as are shown, or the
	// page older than those shown.
	async function load(older: boolean) {
		const r = ++run;
		const before = older ? (requests.at(-1)?.id ?? 0n) : 0n;
		const limit = older ? pageSize : Math.max(pageSize, requests.length);
		loading = true;
		try {
			const res = await admin.listRequests({ name, before, limit });
			if (r !== run) return;
			requests = older ? [...requests, ...res.requests] : res.requests;
			more = res.requests.length === limit;
			error = undefined;
			loaded = true;
		} catch (err) {
			if (r === run) error = err;
		} finally {
			if (r === run) loading = false;
		}
	}

	// Read again from the newest when the filter changes, and whenever the
	// status is polled.
	let shownFor = '';
	$effect(() => {
		void live.updated;
		const n = name;
		untrack(() => {
			if (n !== shownFor) {
				shownFor = n;
				requests = [];
				loaded = false;
			}
			void load(false);
		});
	});
</script>

<PageHeader
	title="Requests"
	lead={name
		? `Rebuilds and retries of ${name}, newest first.`
		: 'Rebuilds and retries, newest first. A process running the projection or reactor runs each one.'}
>
	{#if name}<Button variant="outline" size="sm" href={links.requests()}>Show every request</Button>{/if}
</PageHeader>

{#if error}<Failure {error} title="Listing the requests failed" />{/if}
{#if !loaded && !error}
	<Skeleton class="h-40 rounded-lg" />
{:else if loaded && !requests.length}
	<Empty>No rebuild or retry was requested{name ? ` of ${name}` : ''}.</Empty>
{:else if requests.length}
	<RequestTable {requests} oncancel={() => load(false)} />
	{#if more}
		<div class="flex justify-end">
			<Button variant="outline" size="sm" disabled={loading} onclick={() => load(true)}>Older requests</Button>
		</div>
	{/if}
{/if}
