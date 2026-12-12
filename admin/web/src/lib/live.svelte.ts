// live keeps what every page shows of the application up to date: its
// status, polled while the tab is visible, and what it registered.
import { type Application, type GetStatusResponse, type Progress, type Request } from '#gen/urdr/v1/admin_pb.js';
import { admin } from './api.js';

// every is how often the status is polled, and slowest how far the
// interval grows while polling fails.
export const every = 10_000;
const slowest = 5 * 60_000;
// The application's registrations change rarely, so they are read again
// at most this often.
const appEvery = 60_000;

class Live {
	status = $state.raw<GetStatusResponse>();
	app = $state.raw<Application>();
	readableTypes = $derived(this.app?.streamTypes.filter((t) => t.readable) ?? []);
	// The requests pending or running.
	active = $state.raw<Request[]>([]);
	// Why the last poll failed, and when the next one is.
	error = $state.raw<unknown>();
	retryAt = $state<number>();
	updated = $state<number>();
	// The time, a second at most behind, for what shows how long ago.
	now = $state(Date.now());

	#timer: ReturnType<typeof setTimeout> | undefined;
	#delay = every;
	#appRead = 0;
	#appWanted = false;
	#polling: Promise<void> | undefined;
	#next: Promise<void> | undefined;

	// start polls until the returned function is called.
	start(): () => void {
		const visible = () => {
			if (!document.hidden) void this.refresh();
		};
		const clock = setInterval(() => (this.now = Date.now()), 1000);
		document.addEventListener('visibilitychange', visible);
		void this.refresh();
		return () => {
			clearInterval(clock);
			clearTimeout(this.#timer);
			document.removeEventListener('visibilitychange', visible);
		};
	}

	// refresh polls now, and schedules the next poll; a page calls it after
	// it changes something, with app to read the registrations again. A
	// poll already under way may have read before the change, so another
	// follows it.
	refresh(app = false): Promise<void> {
		if (app) this.#appWanted = true;
		if (this.#polling) {
			this.#next ??= this.#polling.then(() => {
				this.#next = undefined;
				return this.refresh();
			});
			return this.#next;
		}
		this.#polling = this.#poll().finally(() => (this.#polling = undefined));
		return this.#polling;
	}

	async #poll() {
		clearTimeout(this.#timer);
		const readApp = this.#appWanted || Date.now() - this.#appRead >= appEvery;
		this.#appWanted = false;
		try {
			const [status, app, requests] = await Promise.all([
				admin.getStatus({}),
				readApp ? admin.getApplication({}) : undefined,
				admin.listRequests({ open: true })
			]);
			this.status = status;
			if (app) {
				this.app = app.application;
				this.#appRead = Date.now();
			}
			this.active = requests.requests;
			this.error = undefined;
			this.retryAt = undefined;
			this.updated = Date.now();
			this.#delay = every;
		} catch (err) {
			if (readApp) this.#appWanted = true;
			this.error = err;
			this.#delay = Math.min(this.#delay * 2, slowest);
			this.retryAt = Date.now() + this.#delay;
		}
		if (!document.hidden) this.#timer = setTimeout(() => void this.refresh(), this.#delay);
	}
}

export const live = new Live();

// readable is whether the admin server reads the events of the stream type,
// so that its streams can be listed.
export function readable(streamType: string): boolean {
	return live.readableTypes.some((t) => t.name === streamType);
}

// health orders progress for the page: stopped first, then failing, then
// the furthest behind.
export function health(p: Progress): number {
	if (p.stopped) return 0;
	if (p.error) return 1;
	if (p.behind > 0n) return 2;
	return 3;
}

export function byHealth(a: Progress, b: Progress): number {
	return health(a) - health(b) || (a.behind < b.behind ? 1 : a.behind > b.behind ? -1 : 0) || a.name.localeCompare(b.name);
}

// partitions returns the progress entries belonging to a reactor (its
// aggregate entry, or per-worker entries if present).
export function partitions(reactors: Progress[] | undefined, name: string): Progress[] {
	return (reactors ?? []).filter((p) => p.name === name || p.name.startsWith(`${name}#`));
}

// reactorOf is the reactor a progress entry is of.
export function reactorOf(p: Progress): string {
	const i = p.name.lastIndexOf('#');
	return i < 0 ? p.name : p.name.slice(0, i);
}

// done is how much of the events a projection or reactor passed, in percent:
// its total events passed against those passed and behind.
export function done(p: Progress): number {
	const all = p.totalEvents + p.behind;
	if (all === 0n) return 100;
	return Number((p.totalEvents * 10000n) / all) / 100;
}

// Health is how the application's background work is: "ok" when all of it
// runs, "warn" when some retries or a scheduled command is overdue, "bad"
// when a projection stopped.
export type Health = 'ok' | 'warn' | 'bad' | 'unknown';

export function healthOf(status: GetStatusResponse | undefined): Health {
	if (!status) return 'unknown';
	const all = [...status.projections, ...status.reactors];
	if (all.some((p) => p.stopped)) return 'bad';
	if (all.some((p) => p.error) || status.overdue > 0) return 'warn';
	return 'ok';
}
