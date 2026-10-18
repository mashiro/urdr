// postbuild.js makes the built index.html work under any path prefix and
// under the console's Content-Security-Policy: it makes the asset URLs
// relative, and moves SvelteKit's inline start script to _app/boot.js.
import { readFileSync, writeFileSync } from 'node:fs';

const dist = new URL('../../dist/', import.meta.url);
let html = readFileSync(new URL('index.html', dist), 'utf8');

html = html.replaceAll('href="/_app/', 'href="./_app/');

const script = /<script>\n([\s\S]*?)\n\t*<\/script>/;
const start = html.match(script);
if (!start) throw new Error('postbuild: no start script in index.html');
// boot.js is in _app/, and import() resolves against the script's URL.
const boot = start[1].replaceAll('import("/_app/', 'import("./');
if (boot.includes('"/_app/')) throw new Error('postbuild: an absolute _app URL is left in the start script');
writeFileSync(new URL('_app/boot.js', dist), boot.replace(/^\t+/gm, '') + '\n');
// A classic script where the inline one was: it mounts on its parent
// element (document.currentScript), so it runs while the page loads.
html = html.replace(script, '<script src="./_app/boot.js"></script>');
if (html.includes('"/_app/')) throw new Error('postbuild: an absolute _app URL is left in index.html');
writeFileSync(new URL('index.html', dist), html);
