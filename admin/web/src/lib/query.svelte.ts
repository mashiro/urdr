import { denied as refused } from './api.js';

// Query is what a page reads from AdminService: the latest answer, or why
// it failed. Only the latest run's answer is kept, so that a slow answer
// to an earlier run does not replace a newer one.
export class Query<T> {
	value = $state.raw<T>();
	error = $state.raw<unknown>();
	loading = $state(false);
	#run = 0;

	async run(read: () => Promise<T>): Promise<void> {
		const run = ++this.#run;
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
// whether the server refused it as not allowed, so that its button can
// stay disabled.
export class Action {
	busy = $state(false);
	error = $state.raw<unknown>();
	denied = $derived(refused(this.error));

	async run<T>(call: () => Promise<T>): Promise<T | undefined> {
		this.busy = true;
		this.error = undefined;
		try {
			return await call();
		} catch (err) {
			this.error = err;
			return undefined;
		} finally {
			this.busy = false;
		}
	}
}
