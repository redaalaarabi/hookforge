// Server-side only. The admin token never reaches the browser.
const base = process.env.HOOKFORGE_API_URL ?? "http://127.0.0.1:8080";
const token = process.env.HOOKFORGE_ADMIN_TOKEN ?? "";

export type EndpointHealth = {
  id: string;
  url: string;
  ordering: string;
  max_concurrency: number;
  consecutive_failures: number;
  circuit: "closed" | "open" | "half-open";
  highest_seq: number;
  ready: number;
  in_flight: number;
  dead: number;
  done: number;
};

export type Timeline = {
  highest_seq: number;
  open: { status: "pending" | "dead"; from: number; to: number; since: string }[];
  minutes: { minute: string; ok: number; failed: number }[];
};

export type DeadLetter = {
  seq: number;
  event_id: string;
  event_type: string;
  entity_id: string;
  entity_version: number;
  attempts: number;
  created_at: string;
  last_status_code: number | null;
  last_error: string | null;
};

export async function call(path: string, init?: RequestInit): Promise<Response> {
  return fetch(base + path, {
    ...init,
    cache: "no-store",
    headers: { authorization: `Bearer ${token}`, "content-type": "application/json", ...(init?.headers ?? {}) },
  });
}

async function get<T>(path: string): Promise<T> {
  const res = await call(path);
  if (!res.ok) throw new Error(`API ${path} returned HTTP ${res.status}`);
  return (await res.json()) as T;
}

export const endpoints = () => get<EndpointHealth[]>("/api/admin/endpoints");
export const timeline = (id: string) => get<Timeline>(`/api/admin/endpoints/${encodeURIComponent(id)}/timeline`);
export const deadLetters = (id: string) => get<DeadLetter[]>(`/api/admin/endpoints/${encodeURIComponent(id)}/dead-letters`);
