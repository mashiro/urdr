<!-- Requests, newest first, with what became of each. -->
<script lang="ts">
	import { Button } from '#lib/components/ui/button/index.js';
	import * as Table from '#lib/components/ui/table/index.js';
	import { admin, ago, clock, count } from '#lib/api.js';
	import { links } from '#lib/links.js';
	import { live } from '#lib/live.svelte.js';
	import { Action } from '#lib/query.svelte.js';
	import { RequestKind, RequestState, type Request } from '#gen/urdr/v1/admin_pb.js';
	import Failure from './failure.svelte';
	import RequestStateBadge from './request-state.svelte';

	let {
		requests,
		compact = false,
		oncancel
	}: { requests: Request[]; compact?: boolean; oncancel?: () => void } = $props();

	// A request pending this long likely waits for a process that is not
	// running.
	const stale = 5 * 60_000;

	const cancel = new Action();
	async function onCancel(id: bigint) {
		if ((await cancel.run(() => admin.cancelRequest({ id }))) !== undefined) {
			await live.refresh();
			oncancel?.();
		}
	}

	// runner is what runs the request: any process running the application
	// rebuilds an inline projection.
	const runner = (r: Request) =>
		r.kind === RequestKind.REBUILD && live.app?.projections.some((p) => p.name === r.name && !p.background)
			? 'a process running the application'
			: `a process running ${r.name}`;
	const pendingFor = (r: Request) => (r.requestedAt ? live.now - Number(r.requestedAt.seconds) * 1000 : 0);
</script>

{#if cancel.error}<Failure error={cancel.error} title="Canceling failed" />{/if}
<div class="overflow-x-auto rounded-lg border">
	<Table.Root class={compact ? '' : 'min-w-[860px]'}>
		<Table.Header class="bg-muted">
			<Table.Row>
				<Table.Head class="ps-4 text-end">Id</Table.Head>
				<Table.Head>Kind</Table.Head>
				{#if !compact}<Table.Head>Name</Table.Head>{/if}
				<Table.Head>State</Table.Head>
				<Table.Head>Requested</Table.Head>
				<Table.Head>By</Table.Head>
				<Table.Head>Result</Table.Head>
				{#if !compact}<Table.Head class="pe-4"><span class="sr-only">Actions</span></Table.Head>{/if}
			</Table.Row>
		</Table.Header>
		<Table.Body>
			{#each requests as r (r.id)}
				<Table.Row>
					<Table.Cell class="ps-4 text-end font-mono tabular-nums">{count(r.id)}</Table.Cell>
					<Table.Cell>
						{#if r.kind === RequestKind.RETRY}
							Retry {#if r.eventKey}<a class="link text-muted-foreground font-mono" href={links.event(r.eventKey)}>{r.eventKey}</a>{/if}
						{:else if r.kind === RequestKind.REBUILD}
							Rebuild
						{:else if r.kind === RequestKind.SKIP_FAILED}
							Skip {#if r.eventKey}<a class="link text-muted-foreground font-mono" href={links.event(r.eventKey)}>{r.eventKey}</a>{/if}
						{:else if r.kind === RequestKind.PAUSE}
							Pause
						{:else if r.kind === RequestKind.RESUME}
							Resume
						{:else if r.kind === RequestKind.UNSCHEDULE}
							Unschedule
						{:else}
							Unknown
						{/if}
					</Table.Cell>
					{#if !compact}<Table.Cell class="font-mono">{r.name}</Table.Cell>{/if}
					<Table.Cell><RequestStateBadge state={r.state} /></Table.Cell>
					<Table.Cell>{clock(r.requestedAt)}</Table.Cell>
					<Table.Cell>{r.actor || '–'}</Table.Cell>
					<Table.Cell class="max-w-[28rem] whitespace-normal">
						{#if r.state === RequestState.PENDING}
							<span class="text-muted-foreground">
								Waiting for {runner(r)}{pendingFor(r) > stale ? '; none may be running' : ''}
							</span>
						{:else if r.state === RequestState.RUNNING}
							<span class="text-muted-foreground">A process runs it</span>
						{:else if r.state === RequestState.FAILED}
							<span class="text-destructive font-mono text-xs break-all whitespace-pre-wrap">{r.error}</span>
						{:else if r.state === RequestState.EXPIRED}
							<span class="text-muted-foreground">
								{r.error || 'No process ran it'}{r.finishedAt ? `, ${ago(r.finishedAt, live.now)}` : ''}
							</span>
						{:else if r.kind === RequestKind.RESUME || r.kind === RequestKind.SKIP_FAILED || r.kind === RequestKind.PAUSE || r.kind === RequestKind.UNSCHEDULE}
							<span class="text-muted-foreground">Done at once</span>
						{:else if r.finishedAt}
							<span class="text-muted-foreground">
								{r.state === RequestState.CANCELED ? 'Canceled' : 'Finished'}
								{clock(r.finishedAt)}
							</span>
						{/if}
					</Table.Cell>
					{#if !compact}
						<Table.Cell class="pe-4 text-end">
							{#if r.state === RequestState.PENDING}
								<Button
									variant="outline"
									size="sm"
									disabled={cancel.busy || cancel.denied}
									onclick={() => onCancel(r.id)}>Cancel</Button
								>
							{/if}
						</Table.Cell>
					{/if}
				</Table.Row>
			{/each}
		</Table.Body>
	</Table.Root>
</div>
