// live keeps what every page shows of the application up to date: its
// status, polled while the tab is visible, and what it registered.
import { RequestState, type Application, type GetStatusResponse, type Progress, type Request } from '#gen/urdr/v1/admin_pb.js';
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
	// The requests no process has finished yet.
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
	#polling: Promise<void> | undefined;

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
	// it changes something.
	refresh(app = false): Promise<void> {
		if (app) this.#appRead = 0;
		this.#polling ??= this.#poll().finally(() => (this.#polling = undefined));
		return this.#polling;
	}

	async #poll() {
		clearTimeout(this.#timer);
		try {
			const readApp = Date.now() - this.#appRead >= appEvery;
			const [status, app, requests] = await Promise.all([
				admin.getStatus({}),
				readApp ? admin.getApplication({}) : undefined,
				admin.listRequests({ limit: 50 })
			]);
			this.status = status;
			if (app) {
				this.app = app.application;
				this.#appRead = Date.now();
			}
			this.active = requests.requests.filter((r) => r.state === RequestState.PENDING || r.state === RequestState.RUNNING);
			this.error = undefined;
			this.retryAt = undefined;
			this.updated = Date.now();
			this.#delay = every;
		} catch (err) {
			this.error = err;
			this.#delay = Math.min(this.#delay * 2, slowest);
			this.retryAt = Date.now() + this.#delay;
		}
		if (!document.hidden) this.#timer = setTimeout(() => void this.refresh(), this.#delay);
	}
}

export const live = new Live();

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

// partitions are the progress of a reactor's partitions, named
// "<reactor>#<partition>/<partitions>" when it runs in more than one.
export function partitions(reactors: Progress[] | undefined, name: string): Progress[] {
	return (reactors ?? []).filter((p) => p.name === name || p.name.startsWith(`${name}#`));
}

// reactorOf is the reactor a partition's progress is of.
export function reactorOf(p: Progress): string {
	const i = p.name.lastIndexOf('#');
	return i < 0 ? p.name : p.name.slice(0, i);
}
