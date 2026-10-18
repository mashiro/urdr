<!-- Where the operator enters the access token the admin server asks for. -->
<script lang="ts">
	import KeyRoundIcon from '@lucide/svelte/icons/key-round';
	import { Button } from '#lib/components/ui/button/index.js';
	import { Input } from '#lib/components/ui/input/index.js';
	import { Label } from '#lib/components/ui/label/index.js';
	import * as Sheet from '#lib/components/ui/sheet/index.js';
	import * as Sidebar from '#lib/components/ui/sidebar/index.js';
	import { token } from '#lib/api.js';
	import { live } from '#lib/live.svelte.js';

	let open = $state(false);
	let value = $state(token.get());
	let set = $state(token.get() !== '');

	function save(e: SubmitEvent) {
		e.preventDefault();
		token.set(value.trim());
		set = value.trim() !== '';
		open = false;
		void live.refresh(true);
	}
</script>

<Sheet.Root bind:open>
	<Sheet.Trigger>
		{#snippet child({ props })}
			<Sidebar.MenuButton {...props}>
				<KeyRoundIcon /><span>{set ? 'Access token set' : 'Access token'}</span>
			</Sidebar.MenuButton>
		{/snippet}
	</Sheet.Trigger>
	<Sheet.Content side="right">
		<form class="flex h-full flex-col gap-4" onsubmit={save}>
			<Sheet.Header>
				<Sheet.Title>Access token</Sheet.Title>
				<Sheet.Description>
					Sent as <span class="font-mono">Authorization: Bearer</span> on every call, when the admin server's
					interceptors ask for one. It is kept in this tab only, until the tab closes.
				</Sheet.Description>
			</Sheet.Header>
			<div class="flex flex-col gap-2 px-4">
				<Label for="token">Token</Label>
				<Input id="token" type="password" autocomplete="off" class="font-mono" bind:value />
			</div>
			<Sheet.Footer>
				<Button type="submit">Save</Button>
			</Sheet.Footer>
		</form>
	</Sheet.Content>
</Sheet.Root>
