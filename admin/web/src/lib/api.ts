// The console's client of AdminService, at the address the serving Go
// handler writes into index.html.
import { Code, ConnectError, createClient, type Client, type Interceptor } from '@connectrpc/connect';
import { createConnectTransport } from '@connectrpc/connect-web';
import { timestampDate, type Timestamp, type Duration } from '@bufbuild/protobuf/wkt';
import { AdminService } from '#gen/urdr/v1/admin_pb.js';
import { untrack } from 'svelte';
import { resolve } from '$app/paths';
import { auth } from './auth.svelte.js';

function meta(name: string): string {
	return document.querySelector<HTMLMetaElement>(`meta[name="${name}"]`)?.content ?? '';
}

// served says how the console is served: by the application's admin
// server ("embedded") or from the database alone by admin.Standalone
// ("standalone"), and the urdr version of what serves it.
export const served = {
	mode: meta('urdr-mode'),
	version: meta('urdr-version')
};

// bearer sends the token. A page that should read again under a new token
// says so (auth.changes); a call started in an effect does not depend on it.
const bearer: Interceptor = (next) => (req) => {
	const t = untrack(() => auth.token);
	if (t) req.header.set('Authorization', `Bearer ${t}`);
	return next(req);
};

// admin calls the AdminService beside the console, on the same origin, at
// the address index.html gives relative to the console's root. Binary,
// since an event's Any may hold a type only the server's descriptors know.
export const admin: Client<typeof AdminService> = createClient(
	AdminService,
	createConnectTransport({
		baseUrl: new URL(meta('urdr-api') || './', new URL(resolve('/'), location.href)).href,
		useBinaryFormat: true,
		interceptors: [bearer]
	})
);

// denied reports whether a call failed because the caller may not make it.
export function denied(err: unknown): boolean {
	return err instanceof ConnectError && (err.code === Code.PermissionDenied || err.code === Code.Unauthenticated);
}

// notFound reports whether a call failed because what it named is not there.
export function notFound(err: unknown): boolean {
	return err instanceof ConnectError && err.code === Code.NotFound;
}

const integer = new Intl.NumberFormat('en');

// count formats a count.
export function count(n: bigint | number): string {
	return integer.format(n);
}

export { parseEventKey } from './event-key.js';

// date is a timestamp as a Date, or undefined.
export function date(t: Timestamp | undefined): Date | undefined {
	return t ? timestampDate(t) : undefined;
}

// clock formats a time of day, or the date and time when it is not today.
export function clock(t: Timestamp | undefined): string {
	const d = date(t);
	if (!d) return '–';
	const sameDay = d.toDateString() === new Date().toDateString();
	return d.toLocaleString('en-GB', sameDay ? { timeStyle: 'medium' } : { dateStyle: 'medium', timeStyle: 'short' });
}

// ago formats how long ago a time was.
export function ago(t: Timestamp | undefined, now = Date.now()): string {
	const d = date(t);
	if (!d) return '–';
	return span(Math.max(0, now - d.getTime()) / 1000) + ' ago';
}

// lag formats a duration.
export function lag(d: Duration | undefined): string {
	if (!d) return '–';
	return span(Number(d.seconds) + d.nanos / 1e9);
}

function span(seconds: number): string {
	if (seconds < 1) return `${Math.round(seconds * 1000)} ms`;
	if (seconds < 60) return `${Math.round(seconds)} s`;
	const m = Math.floor(seconds / 60);
	if (m < 60) return `${m} min ${Math.round(seconds % 60)} s`;
	const h = Math.floor(m / 60);
	if (h < 48) return `${h} h ${m % 60} min`;
	return `${Math.floor(h / 24)} days`;
}

// message is what an error says, for the page.
export function message(err: unknown): string {
	if (err instanceof ConnectError) return err.rawMessage || Code[err.code];
	return err instanceof Error ? err.message : String(err);
}

// eventCase is the union case an event's JSON holds, e.g. "itemAdded".
export function eventCase(json: string): string | undefined {
	try {
		const v: unknown = JSON.parse(json);
		return v && typeof v === 'object' ? Object.keys(v)[0] : undefined;
	} catch {
		return undefined;
	}
}

// pretty indents an event's JSON, or returns it as it is when it does not
// parse.
export function pretty(json: string): string {
	try {
		return JSON.stringify(JSON.parse(json), null, 2);
	} catch {
		return json;
	}
}

// minor is a release version's major and minor, or nothing for a version
// that is not compared: a development build, or none.
export function minor(version: string): string | undefined {
	if (version.startsWith('v0.0.0-') || version.includes('+dirty')) return undefined;
	return /^v(\d+\.\d+)\./.exec(version)?.[1];
}
