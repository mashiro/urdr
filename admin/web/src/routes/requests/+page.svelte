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
	let older = $state(false);
	let more = $state(false);
	let run = 0;

	// load reads the newest requests again, as many as are shown, or the
	// page older than those shown.
	async function load(which: 'newest' | 'older') {
		const r = ++run;
		const next = which === 'older';
		const before = next ? (requests.at(-1)?.id ?? 0n) : 0n;
		const limit = next ? pageSize : Math.max(pageSize, requests.length);
		loading = true;
		older = next;
		try {
			const res = await admin.listRequests({ name, before, limit });
			if (r !== run) return;
			requests = next ? [...requests, ...res.requests] : res.requests;
			more = res.requests.length === limit;
			error = undefined;
			loaded = true;
		} catch (err) {
			if (r === run) error = err;
		} finally {
			if (r === run) loading = older = false;
		}
	}

	// Read again from the newest when the filter changes, and whenever the
	// status is polled, unless an older page is being read.
	let shownFor = '';
	$effect(() => {
		void live.updated;
		const n = name;
		untrack(() => {
			if (n !== shownFor) {
				shownFor = n;
				requests = [];
				loaded = false;
			} else if (older) {
				return;
			}
			void load('newest');
		});
	});
</script>

<PageHeader
	title="Requests"
	lead={name
		? `Rebuilds, retries, resumes and skips of ${name}, newest first.`
		: 'Rebuilds and retries, which a process running the projection or reactor runs, and the resumes, skips and unschedulings done at once, newest first.'}
>
	{#if name}<Button variant="outline" size="sm" href={links.requests()}>Show every request</Button>{/if}
</PageHeader>

{#if error}<Failure {error} title="Listing the requests failed" />{/if}
{#if !loaded && !error}
	<Skeleton class="h-40 rounded-lg" />
{:else if loaded && !requests.length}
	<Empty>Nothing was requested{name ? ` of ${name}` : ''}.</Empty>
{:else if requests.length}
	<RequestTable {requests} oncancel={() => load('newest')} />
	{#if more}
		<div class="flex justify-end">
			<Button variant="outline" size="sm" disabled={loading} onclick={() => load('older')}>Older requests</Button>
		</div>
	{/if}
{/if}
