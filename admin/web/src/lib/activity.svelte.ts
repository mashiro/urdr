// activity keeps how many events were stored lately, for the pages that
// chart it, polled while one of them shows and the tab is visible.
import { durationFromMs, timestampDate } from '@bufbuild/protobuf/wkt';
import type { GetActivityResponse } from '#gen/urdr/v1/admin_pb.js';
import { admin } from './api.js';

// Window is how far back the activity is counted.
export type Window = '1h' | '6h' | '24h';

export const windows: Record<Window, { label: string; ms: number }> = {
	'1h': { label: 'Last hour', ms: 3_600_000 },
	'6h': { label: 'Last 6 hours', ms: 6 * 3_600_000 },
	'24h': { label: 'Last 24 hours', ms: 24 * 3_600_000 }
};

const every = 30_000;

// Bucket is one bar of the chart: when it begins and its events, in all
// and by stream type.
export type Bucket = { start: Date; total: number; by: Record<string, number> };

class Activity {
	window = $state<Window>('1h');
	value = $state.raw<GetActivityResponse>();
	error = $state.raw<unknown>();
	#users = 0;
	#timer: ReturnType<typeof setTimeout> | undefined;
	#run = 0;
	#visible = () => {
		if (!document.hidden) void this.refresh();
	};

	// start polls while a page that called it shows; call what it returns
	// when the page goes.
	start(): () => void {
		if (this.#users++ === 0) {
			document.addEventListener('visibilitychange', this.#visible);
			void this.refresh();
		}
		let stopped = false;
		return () => {
			if (stopped) return;
			stopped = true;
			if (--this.#users === 0) {
				clearTimeout(this.#timer);
				document.removeEventListener('visibilitychange', this.#visible);
			}
		};
	}

	// setWindow counts over another window, at once.
	setWindow(w: Window) {
		if (w === this.window) return;
		this.window = w;
		this.value = undefined;
		void this.refresh();
	}

	async refresh(): Promise<void> {
		clearTimeout(this.#timer);
		const run = ++this.#run;
		const w = this.window;
		try {
			const value = await admin.getActivity({ window: durationFromMs(windows[w].ms) });
			if (run !== this.#run) return;
			this.value = value;
			this.error = undefined;
		} catch (err) {
			if (run !== this.#run) return;
			this.error = err;
		}
		if (this.#users > 0 && !document.hidden) this.#timer = setTimeout(() => void this.refresh(), every);
	}

	// total is how many events the window holds.
	total = $derived((this.value?.counts ?? []).reduce((n, c) => n + c.count, 0));

	// buckets are the window's bars, each with its events by stream type.
	buckets = $derived.by((): Bucket[] => {
		const v = this.value;
		if (!v?.start || !v.bucket) return [];
		const start = timestampDate(v.start).getTime();
		const step = Number(v.bucket.seconds) * 1000 + v.bucket.nanos / 1e6;
		const n = Math.max(1, v.buckets);
		const out: Bucket[] = Array.from({ length: n }, (_, i) => ({
			start: new Date(start + i * step),
			total: 0,
			// No prototype, as a stream type may be named "constructor".
			by: Object.create(null) as Record<string, number>
		}));
		for (const c of v.counts) {
			const b = out[Math.min(c.bucket, n - 1)];
			b.by[c.streamType] = (b.by[c.streamType] ?? 0) + c.count;
			b.total += c.count;
		}
		return out;
	});

	// byStreamType counts the window's events by stream type.
	byStreamType = $derived.by(() => {
		const m = new Map<string, number>();
		for (const c of this.value?.counts ?? []) m.set(c.streamType, (m.get(c.streamType) ?? 0) + c.count);
		return m;
	});

	// byCase counts the window's events by stream type and case, the most
	// first.
	byCase = $derived.by(() => {
		const m = new Map<string, { streamType: string; event: string; count: number }>();
		for (const c of this.value?.counts ?? []) {
			const k = `${c.streamType}\u0000${c.event}`;
			const e = m.get(k) ?? { streamType: c.streamType, event: c.event, count: 0 };
			e.count += c.count;
			m.set(k, e);
		}
		return [...m.values()].sort((a, b) => b.count - a.count || a.event.localeCompare(b.event));
	});
}

export const activity = new Activity();
