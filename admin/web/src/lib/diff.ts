// A change between two JSON values: where it is, and the value before and
// after in JSON (undefined where there was none).
export type Change = { path: string; before?: string; after?: string };

// diff lists what differs between two JSON texts, field by field and
// element by element. An array's elements are aligned first, so that one
// inserted or removed is one change rather than one for each element after
// it. Numbers compare and show as written, so that an integer past 2^53
// keeps its digits. A text that does not parse is compared as a whole.
export function diff(before: string, after: string): Change[] {
	const out: Change[] = [];
	walk(parse(before), parse(after), '', out);
	return out;
}

// Num is a number as its JSON text wrote it.
class Num {
	text: string;
	constructor(text: string) {
		this.text = text;
	}
}

// Raw is a text that does not parse as JSON.
class Raw {
	text: string;
	constructor(text: string) {
		this.text = text;
	}
}

const absent = Symbol('absent');
type Value = unknown;

function parse(json: string): Value {
	try {
		// The reviver's context has the number's source text where the
		// browser gives it (Chrome 114, Firefox 135, Safari 18.4).
		const reviver = (_: string, v: Value, context?: { source?: string }) =>
			typeof v === 'number' ? new Num(context?.source ?? String(v)) : v;
		return JSON.parse(json, reviver as (key: string, value: Value) => Value);
	} catch {
		return new Raw(json);
	}
}

function isObject(v: Value): v is Record<string, Value> {
	return typeof v === 'object' && v !== null && !Array.isArray(v) && !(v instanceof Num) && !(v instanceof Raw);
}

// text writes a value as JSON, with each number as it was written.
function text(v: Value): string | undefined {
	if (v === absent) return undefined;
	if (v instanceof Num || v instanceof Raw) return v.text;
	if (Array.isArray(v)) return `[${v.map(text).join(',')}]`;
	if (isObject(v))
		return `{${Object.entries(v)
			.map(([k, x]) => `${JSON.stringify(k)}:${text(x)}`)
			.join(',')}}`;
	return JSON.stringify(v);
}

function walk(a: Value, b: Value, path: string, out: Change[]) {
	if (isObject(a) && isObject(b)) {
		const keys = [...Object.keys(a), ...Object.keys(b).filter((k) => !Object.hasOwn(a, k))];
		for (const k of keys) {
			walk(Object.hasOwn(a, k) ? a[k] : absent, Object.hasOwn(b, k) ? b[k] : absent, field(path, k), out);
		}
		return;
	}
	if (Array.isArray(a) && Array.isArray(b)) {
		elements(a, b, path, out);
		return;
	}
	const [x, y] = [text(a), text(b)];
	if (x !== y) out.push({ path, before: x, after: y });
}

// elements lists the changes between two arrays: the elements they share,
// in order, are matched by their JSON, and between two matches the
// elements of each are paired off and compared, and the rest are removed
// (named by their index before) or added (by their index after).
function elements(a: Value[], b: Value[], path: string, out: Change[]) {
	const [ta, tb] = [a.map(text), b.map(text)];
	let i = 0;
	let j = 0;
	for (const [mi, mj] of [...common(ta, tb), [a.length, b.length]]) {
		for (; i < mi && j < mj; i++, j++) walk(a[i], b[j], `${path}[${j}]`, out);
		for (; i < mi; i++) out.push({ path: `${path}[${i}]`, before: ta[i] });
		for (; j < mj; j++) out.push({ path: `${path}[${j}]`, after: tb[j] });
		i++;
		j++;
	}
}

// maxCells bounds the table common fills; past it, only the elements the
// arrays begin and end with are matched.
const maxCells = 1_000_000;

// common returns the index pairs of a longest common subsequence of a and b.
function common(a: (string | undefined)[], b: (string | undefined)[]): [number, number][] {
	let start = 0;
	while (start < a.length && start < b.length && a[start] === b[start]) start++;
	let end = 0;
	while (end < a.length - start && end < b.length - start && a[a.length - 1 - end] === b[b.length - 1 - end]) end++;
	const head = Array.from({ length: start }, (_, k): [number, number] => [k, k]);
	const tail = Array.from({ length: end }, (_, k): [number, number] => [a.length - end + k, b.length - end + k]);
	const [n, m] = [a.length - start - end, b.length - start - end];
	if (n === 0 || m === 0 || (n + 1) * (m + 1) > maxCells) return [...head, ...tail];
	// lcs[x][y] is the length of the longest common subsequence of the
	// middles from x and y on.
	const lcs = Array.from({ length: n + 1 }, () => new Uint32Array(m + 1));
	for (let x = n - 1; x >= 0; x--)
		for (let y = m - 1; y >= 0; y--)
			lcs[x][y] = a[start + x] === b[start + y] ? lcs[x + 1][y + 1] + 1 : Math.max(lcs[x + 1][y], lcs[x][y + 1]);
	const middle: [number, number][] = [];
	for (let x = 0, y = 0; x < n && y < m; ) {
		if (a[start + x] === b[start + y]) {
			middle.push([start + x, start + y]);
			x++;
			y++;
		} else if (lcs[x + 1][y] >= lcs[x][y + 1]) x++;
		else y++;
	}
	return [...head, ...middle, ...tail];
}

// field is the path to an object's field: .name, or ["name"] for a name
// that is not an identifier.
function field(path: string, key: string): string {
	return /^[A-Za-z_$][\w$]*$/.test(key) ? (path ? `${path}.${key}` : key) : `${path}[${JSON.stringify(key)}]`;
}
