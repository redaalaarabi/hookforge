import { call } from "../../../lib/api";

export async function POST(req: Request) {
  const { endpoint, from, to, dry_run } = await req.json();
  if (typeof endpoint !== "string" || !Number.isInteger(from) || !Number.isInteger(to)) {
    return Response.json({ error: "from and to must be whole numbers" }, { status: 400 });
  }
  const res = await call(`/api/admin/endpoints/${encodeURIComponent(endpoint)}/replay`, {
    method: "POST",
    body: JSON.stringify({ from, to, dry_run: dry_run !== false }),
  });
  return new Response(await res.text(), { status: res.status, headers: { "content-type": "application/json" } });
}
