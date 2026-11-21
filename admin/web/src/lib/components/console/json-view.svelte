<!-- JSON, indented and tinted by token; text that does not parse shows as
it is. -->
<script lang="ts">
	import { cn } from '#lib/utils.js';

	let { json, class: className }: { json: string; class?: string } = $props();

	type Token = { text: string; kind?: 'key' | 'string' | 'number' | 'literal' };

	const tokens = $derived.by((): Token[] => {
		let text: string;
		try {
			text = JSON.stringify(JSON.parse(json), null, 2);
		} catch {
			return [{ text: json }];
		}
		const out: Token[] = [];
		const re = /("(?:\\.|[^"\\])*")(\s*:)?|(-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?)|\b(true|false|null)\b/g;
		let last = 0;
		for (const m of text.matchAll(re)) {
			if (m.index > last) out.push({ text: text.slice(last, m.index) });
			if (m[1] !== undefined) {
				out.push({ text: m[1], kind: m[2] ? 'key' : 'string' });
				if (m[2]) out.push({ text: m[2] });
			} else if (m[3] !== undefined) out.push({ text: m[3], kind: 'number' });
			else out.push({ text: m[4], kind: 'literal' });
			last = m.index + m[0].length;
		}
		if (last < text.length) out.push({ text: text.slice(last) });
		return out;
	});
</script>

<pre class={cn('bg-muted overflow-x-auto rounded-md px-4 py-3 font-mono text-[13px] leading-5', className)}>{#each tokens as t, i (i)}{#if t.kind}<span
				class="json-{t.kind}">{t.text}</span
			>{:else}{t.text}{/if}{/each}</pre>
