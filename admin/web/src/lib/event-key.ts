// The server validates positions. Preserve their identity in event links.
export function parseEventKey(s: string): string | undefined {
	return s.trim() || undefined;
}

export function searchEventKey(query: string): string | undefined {
	const key = query.trim().replace(/^#/, '').trim();
	return key.startsWith('s1.') ? key : undefined;
}
