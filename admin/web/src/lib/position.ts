// The server validates positions. Preserve their identity in event links.
export function parsePosition(s: string): string | undefined {
	return s.trim() || undefined;
}

export function searchPosition(query: string): string | undefined {
	const key = query.trim().replace(/^#/, '').trim();
	return key.startsWith('s1.') ? key : undefined;
}
