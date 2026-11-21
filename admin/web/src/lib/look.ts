// look holds how the console colors what it shows: a union case by its
// place among its stream type's cases, so that a case keeps its color on
// every page and the cases of a stream type differ, and a stream type by its
// place among the application's, in the chart colors.
import { live } from './live.svelte.js';

// hue is the hue, in degrees, that the name hashes to.
export function hue(name: string): number {
	let h = 2166136261;
	for (let i = 0; i < name.length; i++) {
		h ^= name.charCodeAt(i);
		h = Math.imul(h, 16777619);
	}
	// Mix the bits, so that names alike land on hues apart.
	h ^= h >>> 16;
	h = Math.imul(h, 0x85ebca6b);
	h ^= h >>> 13;
	h = Math.imul(h, 0xc2b2ae35);
	h ^= h >>> 16;
	// Twelve hues 30° apart tell cases apart better than any degree.
	return ((h >>> 0) % 12) * 30;
}

const charts = ['var(--chart-1)', 'var(--chart-2)', 'var(--chart-3)', 'var(--chart-4)', 'var(--chart-5)'];

// streamColor is the color of the stream type, by its place among the
// stream types.
export function streamColor(types: readonly string[], name: string): string {
	const i = types.indexOf(name);
	if (i < 0) return 'var(--muted-foreground)';
	if (i < charts.length) return charts[i];
	return `oklch(0.65 0.15 ${hue(name)})`;
}

// caseHue is the hue of a stream type's case: the cases of a stream type are
// a golden angle apart from where the stream type's name hashes to, or, for
// a case the application did not register, where its own name hashes to.
export function caseHue(streamType: string | undefined, name: string): number {
	const i = caseIndex(streamType, name);
	if (i < 0) return hue(name);
	return Math.round(hue(streamType ?? '') + i * 137.508) % 360;
}

// caseName is a case as its union's oneof names it (item_added), for a case
// named as in JSON (itemAdded) or either way.
export function caseName(streamType: string | undefined, name: string): string {
	const i = caseIndex(streamType, name);
	return i < 0 ? name : (live.app?.streamTypes.find((t) => t.name === streamType)?.cases[i] ?? name);
}

const fold = (s: string) => s.replaceAll('_', '').toLowerCase();

function caseIndex(streamType: string | undefined, name: string): number {
	const cases = live.app?.streamTypes.find((t) => t.name === streamType)?.cases;
	if (!cases) return -1;
	const i = cases.indexOf(name);
	return i >= 0 ? i : cases.findIndex((c) => fold(c) === fold(name));
}
