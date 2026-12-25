<!-- What the Cell itself is at: the operations in progress, the audit of its log
and the ledgers that it requires. It shows only what there is. -->
<script lang="ts">
	import { Badge } from '#lib/components/ui/badge/index.js';
	import * as Table from '#lib/components/ui/table/index.js';
	import { ago, clock } from '#lib/api.js';
	import { links } from '#lib/links.js';
	import { ledgerName, live } from '#lib/live.svelte.js';
	import { kindName, stageAbout, stageName } from '#lib/operations.js';
	import { cn } from '#lib/utils.js';
	import { AuditStatus_State, LedgerStatus_State, type GetStatusResponse } from '#gen/urdr/v1/admin_pb.js';
	import Section from './section.svelte';
	import Term from './term.svelte';

	let { status }: { status: GetStatusResponse } = $props();

	const audits: Partial<Record<AuditStatus_State, [name: string, tone: string]>> = {
		[AuditStatus_State.PENDING]: ['Pending', ''],
		[AuditStatus_State.FRESH]: ['Fresh', 'border-success/40 bg-success/10'],
		[AuditStatus_State.STALE]: ['Stale', 'border-warning/50 bg-warning/10'],
		[AuditStatus_State.DAMAGED]: ['Damaged', 'border-destructive/40 bg-destructive/10']
	};
	const ledgers: Record<LedgerStatus_State, [name: string, tone: string]> = {
		[LedgerStatus_State.UNSPECIFIED]: ['Unknown', ''],
		[LedgerStatus_State.REQUIRED]: ['Required, not checked here', ''],
		[LedgerStatus_State.READY]: ['Ready', 'border-success/40 bg-success/10'],
		[LedgerStatus_State.PARTIAL]: ['Partly required', 'border-warning/50 bg-warning/10'],
		[LedgerStatus_State.UNAVAILABLE]: ['Unavailable', 'border-warning/50 bg-warning/10'],
		[LedgerStatus_State.OTHER]: ['Another ledger', 'border-destructive/40 bg-destructive/10']
	};
	const audit = $derived(status.audit && audits[status.audit.state]);
</script>

{#snippet state([name, tone]: [string, string])}
	<Badge variant="outline" class={cn('text-foreground', tone)}>{name}</Badge>
{/snippet}

{#if status.operations.length}
	<Section title="Operations in progress">
		<p class="text-muted-foreground">
			One whose process stopped stays here. Complete or abort it with the same ID.
		</p>
		<div class="overflow-x-auto rounded-lg border">
			<Table.Root class="min-w-[760px]">
				<Table.Header class="bg-muted">
					<Table.Row>
						<Table.Head class="ps-4">Kind</Table.Head>
						<Table.Head>ID</Table.Head>
						<Table.Head>Of</Table.Head>
						<Table.Head>Stage</Table.Head>
						<Table.Head class="pe-4">Begun</Table.Head>
					</Table.Row>
				</Table.Header>
				<Table.Body>
					{#each status.operations as op (`${op.kind}/${op.id}`)}
						<Table.Row>
							<Table.Cell class="ps-4">{kindName(op.kind)}</Table.Cell>
							<Table.Cell class="max-w-[18rem] truncate font-mono" title={op.id}>
								<a class="link" href={links.requests(undefined, op.id)}>{op.id}</a>
							</Table.Cell>
							<Table.Cell class="font-mono whitespace-normal">{op.view || op.groups.join(', ') || (op.streamType ? `${op.streamType}-${op.streamId}` : '–')}</Table.Cell>
							<Table.Cell class="whitespace-normal">
								<Badge variant="outline">{stageName(op.stage)}</Badge>
								<span class="text-muted-foreground block text-xs">{stageAbout(op.stage)}</span>
							</Table.Cell>
							<Table.Cell class="pe-4" title={clock(op.begunAt)}>{ago(op.begunAt, live.now)}</Table.Cell>
						</Table.Row>
					{/each}
				</Table.Body>
			</Table.Root>
		</div>
	</Section>
{/if}

{#if status.audit && audit}
	<section class="flex flex-wrap items-center gap-2 text-sm">
		<Term term="audit">Log audit</Term>
		{@render state(audit)}
		{#if status.audit.succeededAt}
			<span class="text-muted-foreground">
				last success {ago(status.audit.succeededAt, live.now)}, valid until {clock(status.audit.expiresAt)}
			</span>
		{/if}
	</section>
{/if}

{#if status.ledgers.length}
	<section class="flex flex-col gap-2 text-sm">
		<Term term="ledger">Ledgers outside of the backup</Term>
		<ul class="flex flex-col gap-2">
			{#each status.ledgers as l (`${l.kind}/${l.id}/${l.state}`)}
				<li class="flex flex-wrap items-center gap-2">
					{@render state(ledgers[l.state] ?? ledgers[LedgerStatus_State.UNSPECIFIED])}
					<span class="first-letter:uppercase">{ledgerName(l)}</span>
					{#if l.id}<span class="text-muted-foreground font-mono text-xs">{l.id}</span>{/if}
					{#if l.reactors.length}<span class="font-mono text-xs">{l.reactors.join(', ')}</span>{/if}
				</li>
			{/each}
		</ul>
	</section>
{/if}
