<!--
	A button that asks before it does something that cannot be undone: the
	operator confirms, after typing a name when typed is given, or any text when
	reason asks for one. onconfirm gets the text.
-->
<script lang="ts">
	import type { Snippet } from 'svelte';
	import * as AlertDialog from '#lib/components/ui/alert-dialog/index.js';
	import { Button, buttonVariants, type ButtonSize, type ButtonVariant } from '#lib/components/ui/button/index.js';
	import { Input } from '#lib/components/ui/input/index.js';
	import { Label } from '#lib/components/ui/label/index.js';

	let {
		title,
		action,
		typed,
		reason,
		variant = 'default',
		triggerVariant = 'outline',
		triggerSize = 'default',
		disabled = false,
		onopen,
		onconfirm,
		trigger,
		children
	}: {
		title: Snippet;
		action: string;
		typed?: string;
		reason?: string;
		variant?: ButtonVariant;
		triggerVariant?: ButtonVariant;
		triggerSize?: ButtonSize;
		disabled?: boolean;
		onopen?: () => void;
		onconfirm: (text: string) => void;
		trigger: Snippet;
		children: Snippet;
	} = $props();

	let open = $state(false);
	let value = $state('');
	const ready = $derived(reason !== undefined ? value.trim() !== '' : typed === undefined || value === typed);

	function confirm(e: SubmitEvent) {
		e.preventDefault();
		if (!ready) return;
		const text = value;
		open = false;
		onconfirm(text);
	}
</script>

<AlertDialog.Root
	bind:open
	onOpenChange={(o) => {
		value = '';
		if (o) onopen?.();
	}}
>
	<AlertDialog.Trigger class={buttonVariants({ variant: triggerVariant, size: triggerSize })} {disabled}>{@render trigger()}</AlertDialog.Trigger>
	<AlertDialog.Content>
		<form class="grid gap-4" onsubmit={confirm}>
			<AlertDialog.Header>
				<AlertDialog.Title>{@render title()}</AlertDialog.Title>
				<AlertDialog.Description>{@render children()}</AlertDialog.Description>
			</AlertDialog.Header>
			{#if reason !== undefined}
				<div class="flex flex-col gap-2">
					<Label for="confirm-reason">{reason}</Label>
					<Input id="confirm-reason" autocomplete="off" bind:value />
				</div>
			{:else if typed !== undefined}
				<div class="flex flex-col gap-2">
					<Label for="confirm-typed">Type <span class="font-mono">{typed}</span> to confirm</Label>
					<Input id="confirm-typed" class="font-mono" autocomplete="off" spellcheck={false} bind:value />
				</div>
			{/if}
			<AlertDialog.Footer>
				<AlertDialog.Cancel type="button">Cancel</AlertDialog.Cancel>
				<Button type="submit" {variant} disabled={!ready}>{action}</Button>
			</AlertDialog.Footer>
		</form>
	</AlertDialog.Content>
</AlertDialog.Root>
