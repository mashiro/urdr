// postbuild.js makes the built index.html work under any path prefix and
// under the console's Content-Security-Policy: it makes the asset URLs
// relative, moves SvelteKit's inline start script to _app/boot.js, and has
// that script take the router's base path from its own URL. The Go handler
// serves index.html for each of the console's pages, and makes its relative
// URLs reach the prefix from the page's path.
import { readFileSync, writeFileSync } from 'node:fs';
import { pathToFileURL } from 'node:url';

const dist = pathToFileURL(`${process.env.CONSOLE_DIST ?? '../dist'}/`);
let html = readFileSync(new URL('index.html', dist), 'utf8');

html = html.replaceAll('href="/_app/', 'href="./_app/');

const script = /<script>\n([\s\S]*?)\n\t*<\/script>/;
const start = html.match(script);
if (!start) throw new Error('postbuild: no start script in index.html');
// boot.js is in _app/, and import() resolves against the script's URL.
let boot = start[1].replaceAll('import("/_app/', 'import("./');
// The console's pages are under the prefix it is served at, which is the
// directory above _app/boot.js.
const base = 'base: ""';
if (!boot.includes(base)) throw new Error('postbuild: no base path in the start script');
boot = boot.replace(base, "base: new URL('..', document.currentScript.src).pathname.slice(0, -1)");
if (boot.includes('"/_app/')) throw new Error('postbuild: an absolute _app URL is left in the start script');
writeFileSync(new URL('_app/boot.js', dist), boot.replace(/^\t+/gm, '') + '\n');
// A classic script where the inline one was: it mounts on its parent
// element (document.currentScript), so it runs while the page loads.
html = html.replace(script, '<script src="./_app/boot.js"></script>');
if (html.includes('"/_app/')) throw new Error('postbuild: an absolute _app URL is left in index.html');
writeFileSync(new URL('index.html', dist), html);
