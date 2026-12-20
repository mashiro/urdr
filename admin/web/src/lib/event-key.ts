// The server validates positions. Preserve their identity in event links.
export function parseEventKey(s: string): string | undefined {
	return s.trim() || undefined;
}
