<!-- What operators did, newest first. -->
<script lang="ts">
	import * as Table from '#lib/components/ui/table/index.js';
	import { clock, count } from '#lib/api.js';
	import { links } from '#lib/links.js';
	import { RequestKind, type Request } from '#gen/urdr/v1/admin_pb.js';

	let { requests }: { requests: Request[] } = $props();
</script>

<div class="overflow-x-auto rounded-lg border">
	<Table.Root class="min-w-[760px]">
		<Table.Header class="bg-muted">
			<Table.Row>
				<Table.Head class="ps-4 text-end">Id</Table.Head>
				<Table.Head>Kind</Table.Head>
				<Table.Head>Name</Table.Head>
				<Table.Head>Requested</Table.Head>
				<Table.Head>By</Table.Head>
				<Table.Head class="pe-4">Error</Table.Head>
			</Table.Row>
		</Table.Header>
		<Table.Body>
			{#each requests as r (r.id)}
				<Table.Row>
					<Table.Cell class="ps-4 text-end font-mono tabular-nums">{count(r.id)}</Table.Cell>
					<Table.Cell>
						{#if r.kind === RequestKind.SKIP_FAILED || r.kind === RequestKind.VIEW_APPLIED}
							{r.kind === RequestKind.VIEW_APPLIED ? 'Recovered update' : 'Skip'} {#if r.position}<a class="link text-muted-foreground font-mono" href={links.event(r.position)}>{r.position}</a>{/if}
						{#if r.omissionOperation}<div class="font-mono text-xs">{r.omissionOperation}</div>{/if}
						{:else if r.kind === RequestKind.RECONCILE_FIXED_SENDS}
							Reconciled sends {#if r.position}<a class="link text-muted-foreground font-mono" href={links.event(r.position)}>{r.position}</a>{/if}
						{:else if r.kind === RequestKind.PAUSE}
							Pause
						{:else if r.kind === RequestKind.RESUME}
							Resume
						{:else if r.kind === RequestKind.UNSCHEDULE}
							Unschedule
						{:else if r.kind === RequestKind.GIVE_UP_FIRING}
							Give up on a firing
						{:else if r.kind === RequestKind.REBOOK}
							Rebook
							{#if r.evidence}<span class="text-muted-foreground block max-w-[20rem] truncate text-xs" title={r.evidence}
									>{r.evidence}</span
								>{/if}
						{:else if r.kind === RequestKind.RECONCILE_SEND}
							Reconcile a send {#if r.position}<a class="link text-muted-foreground font-mono" href={links.event(r.position)}>{r.position}</a>{/if}
							{#if r.evidence}<span class="text-muted-foreground block max-w-[20rem] truncate text-xs" title={r.evidence}
									>{r.evidence}</span
								>{/if}
						{:else if r.kind === RequestKind.HANDLER_VERSION}
							Handler version {count(r.handlerVersion)}
						{:else}
							Unknown
						{/if}
					</Table.Cell>
					<Table.Cell class="font-mono">{r.name}</Table.Cell>
					<Table.Cell>{clock(r.requestedAt)}</Table.Cell>
					<Table.Cell>{r.actor || '–'}</Table.Cell>
					<Table.Cell class="max-w-[32rem] truncate pe-4 font-mono text-xs" title={r.error}>{r.error || '–'}</Table.Cell>
				</Table.Row>
			{/each}
		</Table.Body>
	</Table.Root>
</div>
