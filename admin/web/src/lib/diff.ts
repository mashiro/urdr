// A change between two JSON values: where it is, and the value before and
// after in JSON (undefined where there was none).
export type Change = { path: string; before?: string; after?: string };

// diff lists what differs between two JSON texts, field by field and
// element by element, in the order the fields come. A text that does not
// parse is compared as a whole.
export function diff(before: string, after: string): Change[] {
	const out: Change[] = [];
	walk(parse(before), parse(after), '', out);
	return out;
}

const absent = Symbol('absent');
type Value = unknown;

function parse(json: string): Value {
	try {
		return JSON.parse(json);
	} catch {
		return json;
	}
}

function isObject(v: Value): v is Record<string, Value> {
	return typeof v === 'object' && v !== null && !Array.isArray(v);
}

function text(v: Value): string | undefined {
	return v === absent ? undefined : JSON.stringify(v);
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
		for (let i = 0; i < Math.max(a.length, b.length); i++) {
			walk(i < a.length ? a[i] : absent, i < b.length ? b[i] : absent, `${path}[${i}]`, out);
		}
		return;
	}
	const [x, y] = [text(a), text(b)];
	if (x !== y) out.push({ path, before: x, after: y });
}

// field is the path to an object's field: .name, or ["name"] for a name
// that is not an identifier.
function field(path: string, key: string): string {
	return /^[A-Za-z_$][\w$]*$/.test(key) ? (path ? `${path}.${key}` : key) : `${path}[${JSON.stringify(key)}]`;
}
