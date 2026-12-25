// links are the console's own URLs, under the path it is served at.
import { resolve } from '$app/paths';

const query = (params: Record<string, string | undefined>) => {
	const q = new URLSearchParams();
	for (const [k, v] of Object.entries(params)) if (v) q.set(k, v);
	const s = q.toString();
	return s ? `?${s}` : '';
};

export const links = {
	overview: () => resolve('/'),
	map: () => resolve('/map'),
	reactors: () => resolve('/reactors'),
	reactor: (name: string) => resolve('/reactors/[name]', { name: encodeURIComponent(name) }),
	streams: (type?: string, id?: string, oldest?: boolean) =>
		resolve('/streams') + query({ type, id, order: oldest ? 'oldest' : undefined }),
	// streamList is the list of a type's streams whose ids begin with prefix.
	streamList: (type: string, prefix?: string) => resolve('/streams') + query({ type, prefix }),
	event: (position: string) => resolve('/events/[position]', { position: encodeURIComponent(position) }),
	// requests lists what was requested of a reactor or a View, or for one
	// operation, or all.
	requests: (name?: string, operation?: string) => resolve('/requests') + query({ name, operation }),
	// scheduled lists the timers of a reactor, of a processing ID, or all.
	scheduled: (command?: string, reactor?: string, processing?: string) =>
		resolve('/scheduled') + query({ command, reactor, processing }),
	live: (type?: string) => resolve('/live') + query({ type })
};
