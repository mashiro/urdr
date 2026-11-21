// theme is the console's light or dark look: the system's setting, or the
// one the operator picked, which the browser keeps.
export type Mode = 'light' | 'dark' | 'system';

const key = 'urdr-console-theme';

class Theme {
	mode = $state<Mode>('system');
	#dark = $state(false);
	// current is the look shown.
	current = $derived<'light' | 'dark'>(this.mode === 'system' ? (this.#dark ? 'dark' : 'light') : this.mode);

	// start follows the system's setting and shows the look until the
	// returned function is called.
	start(): () => void {
		const m = matchMedia('(prefers-color-scheme: dark)');
		const follow = () => (this.#dark = m.matches);
		follow();
		m.addEventListener('change', follow);
		try {
			const saved = localStorage.getItem(key);
			if (saved === 'light' || saved === 'dark') this.mode = saved;
		} catch {
			// No storage: the system's setting.
		}
		const show = () => {
			const dark = this.current === 'dark';
			document.documentElement.classList.toggle('dark', dark);
			document.documentElement.classList.toggle('light', !dark);
		};
		// At once, so that the first paint has the look; then as it changes.
		show();
		const stop = $effect.root(() => {
			$effect(show);
		});
		return () => {
			m.removeEventListener('change', follow);
			stop();
		};
	}

	set(mode: Mode) {
		this.mode = mode;
		try {
			if (mode === 'system') localStorage.removeItem(key);
			else localStorage.setItem(key, mode);
		} catch {
			// Kept for this page only.
		}
	}
}

export const theme = new Theme();
