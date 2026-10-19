import adapter from '@sveltejs/adapter-static';
import { sveltekit } from '@sveltejs/kit/vite';
import tailwindcss from '@tailwindcss/vite';
import { defineConfig } from 'vite';

export default defineConfig({
	plugins: [
		tailwindcss(),
		sveltekit({
			// Written to admin/dist, which the admin package embeds. The
			// console is a single-page app: its Go handler serves index.html
			// for each of its pages.
			adapter: adapter({ pages: '../dist', assets: '../dist', fallback: 'index.html' }),
			// A fixed name, so that building again changes nothing.
			version: { name: 'console', pollInterval: 0 },
			output: { bundleStrategy: 'single' }
		})
	],
	build: {
		// No data: URIs, which the console's Content-Security-Policy refuses.
		assetsInlineLimit: 0,
		// The console is one bundle on purpose (bundleStrategy: 'single').
		chunkSizeWarningLimit: 1024
	}
});
