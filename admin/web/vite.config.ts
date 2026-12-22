import adapter from '@sveltejs/adapter-static';
import { sveltekit } from '@sveltejs/kit/vite';
import tailwindcss from '@tailwindcss/vite';
import { defineConfig, loadEnv } from 'vite';

// cssHash names a component's styles by where it is under src/ or
// node_modules/, rather than by its absolute path, so that every
// checkout names them the same.
function cssHash({ hash, filename, css }: { hash: (s: string) => string; filename?: string; css: string }) {
	if (!filename) return `svelte-${hash(css)}`;
	const i = filename.lastIndexOf('/node_modules/');
	return `svelte-${hash(i >= 0 ? filename.slice(i + 1) : filename.slice(filename.lastIndexOf('/src/') + 1))}`;
}

// Written to admin/dist, which the admin package embeds, unless
// mise run console:check builds elsewhere to compare.
const dist = loadEnv('', '.', 'CONSOLE_').CONSOLE_DIST ?? '../dist';

export default defineConfig({
	plugins: [
		tailwindcss(),
		sveltekit({
			// The console is a single-page app: its Go handler serves
			// index.html for each of its pages.
			adapter: adapter({ pages: dist, assets: dist, fallback: 'index.html' }),
			// A fixed name, so that building again changes nothing.
			version: { name: 'console', pollInterval: 0 },
			output: { bundleStrategy: 'single' },
			compilerOptions: { cssHash }
		})
	],
	build: {
		// No data: URIs, which the console's Content-Security-Policy refuses.
		assetsInlineLimit: 0,
		// The console is one bundle on purpose (bundleStrategy: 'single').
		chunkSizeWarningLimit: 1536
	}
});
