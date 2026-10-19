// links are the console's own URLs, after the # of the hash router.
import { resolve } from "$app/paths";

const query = (params: Record<string, string | undefined>) => {
  const q = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) if (v) q.set(k, v);
  const s = q.toString();
  return s ? `?${s}` : "";
};

export const links = {
  overview: () => resolve("/"),
  projections: () => resolve("/projections"),
  projection: (name: string) =>
    resolve("/projections/[name]", { name: encodeURIComponent(name) }),
  reactors: () => resolve("/reactors"),
  reactor: (name: string) =>
    resolve("/reactors/[name]", { name: encodeURIComponent(name) }),
  skipped: (name?: string) => resolve("/skipped") + query({ name }),
  streams: (type?: string, id?: string, oldest?: boolean) =>
    resolve("/streams") +
    query({ type, id, order: oldest ? "oldest" : undefined }),
  // streamList is the list of a type's streams whose ids begin with prefix.
  streamList: (type: string, prefix?: string) =>
    resolve("/streams") + query({ type, prefix }),
  event: (position: bigint) =>
    resolve("/events/[position]", { position: position.toString() }),
  requests: (name?: string) => resolve("/requests") + query({ name }),
  scheduled: (command?: string) => resolve("/scheduled") + query({ command }),
  live: (type?: string) => resolve("/live") + query({ type }),
};

// hashQuery is the query of the console's URL, which the hash router keeps
// after the route in the #.
export function hashQuery(url: { hash: string }): URLSearchParams {
  const i = url.hash.indexOf("?");
  return new URLSearchParams(i < 0 ? "" : url.hash.slice(i + 1));
}
