// parseEventKey accepts exported source-scoped keys and local failure positions.
// Source ownership is validated by the server; the UI preserves it in links.
export function parseEventKey(s: string): string | undefined {
	const value = s.trim();
	if (value.startsWith('s1.')) {
		const parts = /^s1\.([A-Za-z0-9_-]+)\.([A-Za-z0-9_-]+)$/.exec(value);
		if (!parts) return undefined;
		try {
			const source = atob(parts[1].replaceAll('-', '+').replaceAll('_', '/'));
			const local = atob(parts[2].replaceAll('-', '+').replaceAll('_', '/'));
			return source && localEventKey(local) ? value : undefined;
		} catch { return undefined; }
	}
	return localEventKey(value);
}

function localEventKey(value: string): string | undefined {
	const m = /^(\d+):(\d+)$/.exec(value);
	if (!m) return undefined;
	const shard = Number(m[1]);
	if (!Number.isInteger(shard) || shard < 0 || shard > 32767) return undefined;
	const seq = BigInt(m[2]);
	if (seq < 1n || seq > 18446744073709551615n) return undefined;
	return `${shard}:${seq}`;
}

