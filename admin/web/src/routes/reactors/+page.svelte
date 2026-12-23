<script lang="ts">
	import Empty from '#lib/components/console/empty.svelte';
	import PageHeader from '#lib/components/console/page-header.svelte';
	import ProgressState from '#lib/components/console/progress-state.svelte';
	import Term from '#lib/components/console/term.svelte';
	import { Skeleton } from '#lib/components/ui/skeleton/index.js';
	import * as Table from '#lib/components/ui/table/index.js';
	import * as Tooltip from '#lib/components/ui/tooltip/index.js';
	import { ago, count, lag, served } from '#lib/api.js';
	import { links } from '#lib/links.js';
	import { byHealth, health, live, partitions } from '#lib/live.svelte.js';
	import { streamColor } from '#lib/look.js';
	import { cn } from '#lib/utils.js';
	import type { Progress } from '#gen/urdr/v1/admin_pb.js';

	const types = $derived((live.app?.streamTypes ?? []).map((t) => t.name));
	const parts = $derived(new Map((live.app?.reactors ?? []).map((r) => [r.name, partitions(live.status?.reactors, r.name).sort(byHealth)])));
	const reactors = $derived(
		[...(live.app?.reactors ?? [])].sort((a, b) => {
			const x = parts.get(a.name)?.[0];
			const y = parts.get(b.name)?.[0];
			return (x ? health(x) : 4) - (y ? health(y) : 4) || a.name.localeCompare(b.name);
		})
	);
	const standalone = served.mode === 'standalone';
	const dot = (p: Progress) =>
		p.stopped ? 'bg-destructive' : p.paused ? 'bg-muted-foreground' : p.error ? 'bg-warning' : p.behind > 0n ? 'bg-info' : 'bg-success';
	const state = (p: Progress) =>
		p.stopped ? 'stopped' : p.paused ? 'paused' : p.error ? 'retrying' : p.behind > 0n ? 'behind' : 'caught up';
</script>

<PageHeader
	title="Reactors"
	lead="What reacts to the application's events after they are stored."
/>

{#if !live.app}
	<Skeleton class="h-40 rounded-lg" />
{:else if !reactors.length}
	<Empty>The application registered no reactor.</Empty>
{:else}
	<div class="overflow-hidden rounded-lg border">
		<Table.Root>
			<Table.Header class="bg-muted">
				<Table.Row>
					<Table.Head class="ps-4">Name</Table.Head>
					<Table.Head>Reacts to</Table.Head>
					<Table.Head><Term term="workers">Workers</Term></Table.Head>
					<Table.Head>State</Table.Head>
					<Table.Head class="text-end"><Term term="behind">Behind</Term></Table.Head>
					<Table.Head class="text-end"><Term term="lag">Oldest unseen</Term></Table.Head>
					<Table.Head class="text-end"><Term term="parked">Parked</Term></Table.Head>
					<Table.Head class={standalone ? 'text-end' : 'pe-4 text-end'}><Term term="skipped">Skipped</Term></Table.Head>
					{#if standalone}<Table.Head class="pe-4">Last seen</Table.Head>{/if}
				</Table.Row>
			</Table.Header>
			<Table.Body>
				{#each reactors as r (r.name)}
					{const ps = $derived(parts.get(r.name) ?? [])}
					{const behind = $derived(ps.reduce((n, p) => n + p.behind, 0n))}
					{const oldest = $derived(ps.filter((p) => p.behind > 0n).sort((a, b) => Number((b.lag?.seconds ?? 0n) - (a.lag?.seconds ?? 0n)))[0])}
					{const parked = $derived(ps.reduce((n, p) => n + p.parked, 0))}
					{const skipped = $derived(ps.reduce((n, p) => n + p.skipped, 0))}
					<Table.Row class={cn(ps[0]?.error && 'bg-warning/5')}>
						<Table.Cell class="ps-4 font-mono"><a class="link" href={links.reactor(r.name)}>{r.name}</a></Table.Cell>
						<Table.Cell>
							<span class="flex flex-wrap gap-2">
								{#each r.streamTypes as t (t)}
									<span class="inline-flex items-center gap-1 font-mono text-xs">
										<span class="size-2 rounded-sm" style="background: {streamColor(types, t)}"></span>{t}
									</span>
								{:else}
									<span class="text-muted-foreground">–</span>
								{/each}
							</span>
						</Table.Cell>
						<Table.Cell>
							<span class="flex items-center gap-2">
								<span class="flex gap-0.5">
									{#each ps as p (p.name)}
										<Tooltip.Root>
											<Tooltip.Trigger>
												{#snippet child({ props })}
													<span {...props} class={cn('block h-4 w-2 rounded-sm', dot(p))} aria-label="{p.name}: {state(p)}" role="img"></span>
												{/snippet}
											</Tooltip.Trigger>
											<Tooltip.Content><span class="font-mono">{p.name}</span>: {state(p)}, {count(p.behind)} behind</Tooltip.Content>
										</Tooltip.Root>
									{/each}
								</span>
								<span class="font-mono tabular-nums">{r.workers}</span>
							</span>
						</Table.Cell>
						<Table.Cell>
							{#if ps[0]}<ProgressState progress={ps[0]} short detail />{:else}<span class="text-muted-foreground">–</span>{/if}
						</Table.Cell>
						<Table.Cell class={cn('text-end font-mono tabular-nums', behind > 0n && 'font-semibold')}>{ps.length ? count(behind) : '–'}</Table.Cell>
						<Table.Cell class="text-end tabular-nums">{oldest ? lag(oldest.lag) : '–'}</Table.Cell>
						<Table.Cell class={cn('text-end font-mono tabular-nums', parked > 0 && 'font-semibold')}>{ps.length ? count(parked) : '–'}</Table.Cell>
						<Table.Cell class={standalone ? 'text-end font-mono tabular-nums' : 'pe-4 text-end font-mono tabular-nums'}>
							{#if !ps.length}–{:else if skipped}<a class="link" href={links.skipped(r.name)}>{count(skipped)}</a>{:else}0{/if}
						</Table.Cell>
						{#if standalone}<Table.Cell class="pe-4">{ago(r.lastSeenAt, live.now)}</Table.Cell>{/if}
					</Table.Row>
				{/each}
			</Table.Body>
		</Table.Root>
	</div>
{/if}
