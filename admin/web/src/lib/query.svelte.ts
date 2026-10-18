import { denied as refused } from './api.js';
import { auth } from './auth.svelte.js';

// Query is what a page reads from AdminService: the latest answer, or why
// it failed. Only the latest run's answer is kept, so that a slow answer
// to an earlier run does not replace a newer one. A run for another key
// (another event, say) drops the answer for the last key at once, so that
// it is not shown as the new one's.
export class Query<T> {
	value = $state.raw<T>();
	error = $state.raw<unknown>();
	loading = $state(false);
	#run = 0;
	#key: unknown;

	async run(read: () => Promise<T>, key?: unknown): Promise<void> {
		const run = ++this.#run;
		if (key !== this.#key) {
			this.#key = key;
			this.value = undefined;
			this.error = undefined;
		}
		this.loading = true;
		try {
			const value = await read();
			if (run !== this.#run) return;
			this.value = value;
			this.error = undefined;
		} catch (err) {
			if (run !== this.#run) return;
			this.value = undefined;
			this.error = err;
		} finally {
			if (run === this.#run) this.loading = false;
		}
	}
}

// Action is a call that changes something, with why it last failed and
// whether the server refused it as not allowed, so that its button stays
// disabled until the operator enters another access token.
export class Action {
	busy = $state(false);
	error = $state.raw<unknown>();
	#tokenChanges = $state(0);
	denied = $derived(refused(this.error) && this.#tokenChanges === auth.changes);

	// reset forgets why it last failed.
	reset() {
		this.error = undefined;
	}

	async run<T>(call: () => Promise<T>): Promise<T | undefined> {
		this.busy = true;
		this.error = undefined;
		try {
			return await call();
		} catch (err) {
			this.error = err;
			this.#tokenChanges = auth.changes;
			return undefined;
		} finally {
			this.busy = false;
		}
	}
}
