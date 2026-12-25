<script lang="ts">
	import { timestampFromDate } from '@bufbuild/protobuf/wkt';
	import { untrack } from 'svelte';
	import { page } from '$app/state';
	import Empty from '#lib/components/console/empty.svelte';
	import Failure from '#lib/components/console/failure.svelte';
	import PageHeader from '#lib/components/console/page-header.svelte';
	import RequestTable from '#lib/components/console/request-table.svelte';
	import { Button } from '#lib/components/ui/button/index.js';
	import { Input } from '#lib/components/ui/input/index.js';
	import { Label } from '#lib/components/ui/label/index.js';
	import { Skeleton } from '#lib/components/ui/skeleton/index.js';
	import { admin } from '#lib/api.js';
	import { links } from '#lib/links.js';
	import { live } from '#lib/live.svelte.js';
	import type { Request } from '#gen/urdr/v1/admin_pb.js';

	const pageSize = 50;
	const maxPage = 1000;
	const name = $derived(page.url.searchParams.get('name') ?? '');
	const operationId = $derived(page.url.searchParams.get('operation') ?? '');
	// The period, as the inputs have it: in the time of the browser.
	let since = $state('');
	let until = $state('');
	const time = (s: string) => (s ? timestampFromDate(new Date(s)) : undefined);

	let requests = $state.raw<Request[]>([]);
	let error = $state.raw<unknown>();
	let loaded = $state(false);
	let loading = $state(false);
	let older = $state(false);
	// The last id of the page before, or 0 when there is no older request.
	let next = $state(0n);
	let run = 0;

	// load reads the newest requests again, as many as are shown, or the
	// page older than those shown.
	async function load(which: 'newest' | 'older') {
		const r = ++run;
		older = which === 'older';
		const before = older ? next : 0n;
		const limit = older ? pageSize : Math.min(maxPage, Math.max(pageSize, requests.length));
		const shown = older ? requests : [];
		loading = true;
		try {
			const res = await admin.listRequests({ name, operationId, since: time(since), until: time(until), before, limit });
			if (r !== run) return;
			requests = [...shown, ...res.requests];
			next = res.next;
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
		const n = JSON.stringify([name, operationId, since, until]);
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
	lead={`What operators did${name ? ` to ${name}` : ''}${operationId ? ` in the operation ${operationId}` : ''}, newest first. A change of the emission contract, a handover, a switch of a View and an erasure have a request for each stage.`}
>
	{#if name || operationId}<Button variant="outline" size="sm" href={links.requests()}>Show every request</Button>{/if}
</PageHeader>

<div class="flex flex-wrap items-end gap-4">
	<div class="flex flex-col gap-1.5">
		<Label for="since">Since</Label>
		<Input id="since" type="datetime-local" class="w-56" bind:value={since} />
	</div>
	<div class="flex flex-col gap-1.5">
		<Label for="until">Until</Label>
		<Input id="until" type="datetime-local" class="w-56" bind:value={until} />
	</div>
	{#if since || until}<Button variant="outline" size="sm" onclick={() => (since = until = '')}>Any time</Button>{/if}
</div>

{#if error}<Failure {error} title="Listing the requests failed" />{/if}
{#if !loaded && !error}
	<Skeleton class="h-40 rounded-lg" />
{:else if loaded && !requests.length}
	<Empty>There is no such request.</Empty>
{:else if requests.length}
	<RequestTable {requests} />
	{#if next}
		<div class="flex justify-end">
			<Button variant="outline" size="sm" disabled={loading} onclick={() => load('older')}>Older requests</Button>
		</div>
	{/if}
{/if}
