// The server validates positions. Preserve their identity in event links.
export function parsePosition(s: string): string | undefined {
	return s.trim() || undefined;
}

// searchPosition recognizes the parts of a position in any version of the
// format, because the server refuses a position that it cannot read.
export function searchPosition(query: string): string | undefined {
	const key = query.trim().replace(/^#/, '').trim();
	return /^p\d+(\.[\w-]+){2}$/.test(key) ? key : undefined;
}
