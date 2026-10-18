// The console's client of AdminService, at the address the serving Go
// handler writes into index.html.
import { Code, ConnectError, createClient, type Client, type Interceptor } from '@connectrpc/connect';
import { createConnectTransport } from '@connectrpc/connect-web';
import { timestampDate, type Timestamp, type Duration } from '@bufbuild/protobuf/wkt';
import { AdminService } from '#gen/urdr/v1/admin_pb.js';

function meta(name: string): string {
	return document.querySelector<HTMLMetaElement>(`meta[name="${name}"]`)?.content ?? '';
}

// served says how the console is served: by the application's admin
// server ("embedded") or by urdr admin from the database ("standalone"),
// and the urdr version of what serves it.
export const served = {
	mode: meta('urdr-mode'),
	version: meta('urdr-version')
};

const tokenKey = 'urdr-console-token';

// token is the access token the admin server's interceptors ask for, as
// the operator entered it for this tab.
export const token = {
	get(): string {
		try {
			return sessionStorage.getItem(tokenKey) ?? '';
		} catch {
			return '';
		}
	},
	set(value: string) {
		try {
			if (value) sessionStorage.setItem(tokenKey, value);
			else sessionStorage.removeItem(tokenKey);
		} catch {
			// Storage refused: the token is not kept.
		}
	}
};

const bearer: Interceptor = (next) => (req) => {
	const t = token.get();
	if (t) req.header.set('Authorization', `Bearer ${t}`);
	return next(req);
};

// admin calls the AdminService beside the console, on the same origin.
// Binary, since an event's Any may hold a type only the server's
// descriptors know.
export const admin: Client<typeof AdminService> = createClient(
	AdminService,
	createConnectTransport({
		baseUrl: new URL(meta('urdr-api') || './', location.href).href,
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

// count formats a count or a position.
export function count(n: bigint | number): string {
	return integer.format(n);
}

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
