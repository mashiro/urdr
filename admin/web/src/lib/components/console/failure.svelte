<!-- An error from AdminService, as an alert. -->
<script lang="ts">
	import CircleAlertIcon from '@lucide/svelte/icons/circle-alert';
	import * as Alert from '#lib/components/ui/alert/index.js';
	import { denied, message, served } from '#lib/api.js';

	let { error, title = 'The request failed' }: { error: unknown; title?: string } = $props();
</script>

<Alert.Root variant="destructive">
	<CircleAlertIcon />
	<Alert.Title>{denied(error) ? 'Not allowed' : title}</Alert.Title>
	<Alert.Description>
		<p class="font-mono text-xs break-all whitespace-pre-wrap">{message(error)}</p>
		{#if denied(error) && served.mode === 'embedded'}
			<p>The admin server refused the call. Set an access token from the sidebar if it asks for one.</p>
		{/if}
	</Alert.Description>
</Alert.Root>
