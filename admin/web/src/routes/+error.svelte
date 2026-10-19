<!-- What the console shows at a path under it that is none of its pages. -->
<script lang="ts">
	import { page } from '$app/state';
	import PageHeader from '#lib/components/console/page-header.svelte';
	import { links } from '#lib/links.js';
</script>

<PageHeader title={page.status === 404 ? 'Not found' : 'Error'} />
<p class="text-muted-foreground">
	{page.status === 404 ? 'The console has no page at this path.' : page.error?.message}
	<a href={links.overview()} class="text-foreground underline underline-offset-4">Go to the overview</a>.
</p>
