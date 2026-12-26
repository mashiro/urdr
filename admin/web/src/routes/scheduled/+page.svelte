<script lang="ts">
	import ChevronRightIcon from '@lucide/svelte/icons/chevron-right';
	import XIcon from '@lucide/svelte/icons/x';
	import { untrack } from 'svelte';
	import { page } from '$app/state';
	import JsonView from '#lib/components/console/json-view.svelte';
	import ScheduledState from '#lib/components/console/scheduled-state.svelte';
	import Confirm from '#lib/components/console/confirm.svelte';
	import Empty from '#lib/components/console/empty.svelte';
	import Failure from '#lib/components/console/failure.svelte';
	import PageHeader from '#lib/components/console/page-header.svelte';
	import { Button } from '#lib/components/ui/button/index.js';
	import { Skeleton } from '#lib/components/ui/skeleton/index.js';
	import * as Table from '#lib/components/ui/table/index.js';
	import { admin, clock, count, served } from '#lib/api.js';
	import { links } from '#lib/links.js';
	import { live } from '#lib/live.svelte.js';
	import { Action } from '#lib/query.svelte.js';
	import type { ScheduledCommand } from '#gen/urdr/v1/admin_pb.js';

	const pageSize = 50;
	const command = $derived(page.url.searchParams.get('command') ?? '');
	const reactor = $derived(page.url.searchParams.get('reactor') ?? '');
	const processing = $derived(page.url.searchParams.get('processing') ?? '');
	const owner = $derived(reactor || processing);

	let commands = $state.raw<ScheduledCommand[]>([]);
	let error = $state.raw<unknown>();
	let loaded = $state(false);
	let loading = $state(false);
	let later = $state(false);
	let more = $state(false);
	let run = 0;

	// load reads the soonest commands again, as many as are shown, or the
	// page after those shown.
	async function load(which: 'soonest' | 'later') {
		const r = ++run;
		const next = which === 'later';
		const last = next ? commands.at(-1) : undefined;
		const limit = next ? pageSize : Math.max(pageSize, commands.length);
		loading = true;
		later = next;
		try {
			const res = await admin.listScheduledCommands({
				command,
				reactor,
				processingId: processing,
				limit,
				afterKey: last?.key ?? '',
				afterNextAt: last?.nextAt
			});
			if (r !== run) return;
			// A command put off since the page before may come again.
			const shown = new Set(next ? commands.map((c) => c.key) : []);
			commands = next ? [...commands, ...res.commands.filter((c) => !shown.has(c.key))] : res.commands;
			more = res.commands.length === limit;
			error = undefined;
			loaded = true;
		} catch (err) {
			if (r === run) error = err;
		} finally {
			if (r === run) loading = later = false;
		}
	}

	// Read again from the soonest when the filter changes, and whenever the
	// status is polled, unless a later page is being read.
	let shownFor: string | undefined;
	$effect(() => {
		void live.updated;
		const c = JSON.stringify([command, reactor, processing]);
		untrack(() => {
			if (c !== shownFor) {
				shownFor = c;
				commands = [];
				loaded = false;
			} else if (later) {
				return;
			}
			void load('soonest');
		});
	});

	let open = $state<string>();
	const decision = new Action();
	async function decide(key: string, call: () => Promise<unknown>) {
		if ((await decision.run(call)) !== undefined) {
			if (open === key) open = undefined;
			await Promise.all([load('soonest'), live.refresh()]);
		}
	}
	const onCancel = (key: string, giveUp: boolean) => decide(key, () => admin.cancelScheduledCommand({ key, giveUp }));
	const onRebook = (key: string, evidence: string) => decide(key, () => admin.rebookScheduledCommand({ key, evidence }));

	const putOff = (c: ScheduledCommand) => c.attempts > 0;
</script>

<PageHeader
	title="Scheduled commands"
	lead={owner
		? `The commands the timers of ${owner} scheduled, the soonest first. A process running the application runs each when it is due; unschedule one before that so that it never runs.`
		: 'Commands scheduled to run later, the soonest first: by the timer of an event handler (Schedule), or by ScheduleAt. A process running the application runs each when it is due; unschedule one before that so that it never runs.'}
>
	{#if command || owner}<Button variant="outline" size="sm" href={links.scheduled()}>Show every command</Button>{/if}
</PageHeader>

{#if decision.error}<Failure error={decision.error} title="Changing the scheduled command failed" />{/if}
{#if error}<Failure {error} title="Listing the scheduled commands failed" />{/if}
{#if !loaded && !error}
	<Skeleton class="h-40 rounded-lg" />
{:else if loaded && !commands.length}
	<Empty>
		No command{command ? ` ${command}` : ''} is scheduled{#if reactor}{' '}by the timers of
			<a class="link font-mono" href={links.reactor(reactor)}>{reactor}</a>{:else if processing}{' '}by the timers of
			<span class="font-mono">{processing}</span>{/if}.
	</Empty>
{:else if commands.length}
	<div class="overflow-x-auto rounded-lg border">
		<Table.Root class="min-w-[900px]">
			<Table.Header class="bg-muted">
				<Table.Row>
					<Table.Head class="w-8 ps-4"><span class="sr-only">Show</span></Table.Head>
					<Table.Head>Key</Table.Head>
					<Table.Head>Scheduled by</Table.Head>
					<Table.Head>Command</Table.Head>
					<Table.Head>Due</Table.Head>
					<Table.Head>State</Table.Head>
					<Table.Head>Actor</Table.Head>
					<Table.Head class="pe-4"><span class="sr-only">Actions</span></Table.Head>
				</Table.Row>
			</Table.Header>
			<Table.Body>
				{#each commands as c (c.key)}
					<Table.Row data-state={open === c.key ? 'selected' : undefined}>
						<Table.Cell class="ps-4">
							<Button
								variant="ghost"
								size="icon-sm"
								aria-expanded={open === c.key}
								aria-label="Show the command"
								onclick={() => (open = open === c.key ? undefined : c.key)}
							>
								<ChevronRightIcon class={open === c.key ? 'rotate-90 transition-transform' : 'transition-transform'} />
							</Button>
						</Table.Cell>
						<Table.Cell class="max-w-[18rem] truncate font-mono" title={c.key}>{c.key}</Table.Cell>
						<Table.Cell class="max-w-[16rem] truncate">
							{#if c.reactor}
								<a class="link font-mono" href={links.reactor(c.reactor)}>{c.reactor}</a>
								<span class="text-muted-foreground ms-1 font-mono text-xs" title="The timer's id">{c.timerId}</span>
							{:else if c.processingId}
								<a class="link font-mono" href={links.scheduled(undefined, undefined, c.processingId)} title={c.handlerName ? `Stored as ${c.processingId}` : undefined}>{c.handlerName || c.processingId}</a>
								<span class="text-muted-foreground ms-1 font-mono text-xs" title="The timer's id">{c.timerId}</span>
							{:else}
								<span class="text-muted-foreground">ScheduleAt</span>
								<span class="text-muted-foreground ms-1 font-mono text-xs" title="The name of the reservation">{c.timerId}</span>
							{/if}
						</Table.Cell>
						<Table.Cell class="font-mono">
							<a class="link" href={links.scheduled(c.command, reactor || undefined, processing || undefined)}>{c.command}</a>
						</Table.Cell>
						<Table.Cell>{clock(c.dueAt)}</Table.Cell>
						<Table.Cell>
							<ScheduledState command={c} />
						</Table.Cell>
						<Table.Cell>{c.actor || '–'}</Table.Cell>
						<Table.Cell class="pe-4 text-end">
							<div class="flex justify-end gap-2">
								{#if c.held}
									<Confirm
										action="Rebook"
										triggerSize="sm"
										reason="How do you know?"
										disabled={decision.busy || decision.denied}
										onconfirm={(evidence) => onRebook(c.key, evidence)}
									>
										{#snippet trigger()}Rebook{/snippet}
										{#snippet title()}Rebook <span class="font-mono">{c.key}</span>?{/snippet}
										Rebook the <span class="font-mono">{c.command}</span> only if you know that it did not run after the
										backup and that nothing canceled or replaced it. The database cannot check this, and records what you
										enter.
									</Confirm>
								{/if}
								{#if c.firing}
									<Confirm
										action="Give up"
										variant="destructive"
										triggerSize="sm"
										disabled={decision.busy || decision.denied}
										onconfirm={() => onCancel(c.key, true)}
									>
										{#snippet trigger()}<XIcon />Give up{/snippet}
										{#snippet title()}Give up on <span class="font-mono">{c.key}</span>?{/snippet}
										No process tries the <span class="font-mono">{c.command}</span> again. An earlier attempt may have run it
										already. This cannot be undone.
									</Confirm>
								{:else}
									<Confirm
										action="Unschedule"
										variant="destructive"
										triggerSize="sm"
										disabled={decision.busy || decision.denied}
										onconfirm={() => onCancel(c.key, false)}
									>
										{#snippet trigger()}<XIcon />Unschedule{/snippet}
										{#snippet title()}Unschedule <span class="font-mono">{c.key}</span>?{/snippet}
										The scheduled <span class="font-mono">{c.command}</span> is deleted and never runs. This fails when it
										started to run meanwhile. This cannot be undone.
									</Confirm>
								{/if}
							</div>
						</Table.Cell>
					</Table.Row>
					{#if open === c.key}
						<Table.Row data-state="selected" class="hover:bg-muted">
							<Table.Cell colspan={8} class="px-4 pt-0 pb-4 whitespace-normal">
								<div class="bg-background flex flex-wrap gap-6 rounded-lg border p-4">
									<div class="flex min-w-0 flex-[1_1_320px] flex-col gap-2">
										{#if c.json}
											<JsonView json={c.json} />
										{:else}
											<p class="bg-muted text-muted-foreground rounded-md px-4 py-3">
												{served.mode === 'standalone'
													? 'This server cannot show the command as JSON: the descriptors the application recorded do not decode it.'
													: 'This server cannot show the command as JSON: it shows only the commands on the stream types AdminStreams names.'}
												<span class="mt-2 block font-mono text-xs">{count(c.size)} bytes</span>
											</p>
										{/if}
									</div>
									<dl class="grid flex-[1_1_280px] content-start grid-cols-[8rem_minmax(0,1fr)] gap-x-4 gap-y-2">
										{#if c.reactor}
											<dt class="text-muted-foreground">Reactor</dt>
											<dd class="font-mono break-all">
												<a class="link" href={links.reactor(c.reactor)}>{c.reactor}</a>
											</dd>
										{:else if c.processingId}
											<dt class="text-muted-foreground">Processing ID</dt>
											<dd class="font-mono break-all">{c.handlerName ? `${c.handlerName} (stored as ${c.processingId})` : c.processingId}</dd>
										{/if}
										<dt class="text-muted-foreground">{c.reactor || c.processingId ? 'Timer id' : 'Name'}</dt>
										<dd class="font-mono break-all">{c.timerId}</dd>
										<dt class="text-muted-foreground">Due</dt>
										<dd>{clock(c.dueAt)}</dd>
										{#if putOff(c)}
											<dt class="text-muted-foreground">Next attempt</dt>
											<dd>{clock(c.nextAt)}</dd>
										{/if}
										{#if c.actor}
											<dt class="text-muted-foreground">Actor</dt>
											<dd class="break-all">{c.actor}</dd>
										{/if}
										{#if c.causedBy}
											<dt class="text-muted-foreground">Caused by</dt>
											<dd class="font-mono"><a class="link" href={links.event(c.causedBy)}>event {c.causedBy}</a></dd>
										{/if}
										{#if c.correlationId}
											<dt class="text-muted-foreground">Correlation</dt>
											<dd class="font-mono break-all">{c.correlationId}</dd>
										{/if}
									</dl>
								</div>
							</Table.Cell>
						</Table.Row>
					{/if}
				{/each}
			</Table.Body>
		</Table.Root>
	</div>
	{#if more}
		<div class="flex justify-end">
			<Button variant="outline" size="sm" disabled={loading} onclick={() => load('later')}>Later commands</Button>
		</div>
	{/if}
{/if}
