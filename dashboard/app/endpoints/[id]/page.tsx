import { deadLetters, endpoints, timeline } from "../../../lib/api";
import { ReplayPanel } from "./ReplayPanel";

export const dynamic = "force-dynamic";

export default async function EndpointPage({ params }: { params: Promise<{ id: string }> }) {
  const { id } = await params;
  const [all, tl, dead] = await Promise.all([endpoints(), timeline(id), deadLetters(id)]);
  const ep = all.find((e) => e.id === id);
  if (!ep) return <p>Unknown endpoint.</p>;
  return (
    <>
      <p><a href="/">Back to endpoints</a></p>
      <h1>{ep.id}</h1>
      <p>
        {ep.url}. Ordering: {ep.ordering}. Circuit: <span className={`badge ${ep.circuit}`}>{ep.circuit}</span>.
        Highest sequence assigned: {tl.highest_seq}.
      </p>

      <section aria-labelledby="gaps">
        <h2 id="gaps">Gap timeline</h2>
        {tl.open.length === 0 ? (
          <p>No open gaps. Every assigned sequence was acknowledged.</p>
        ) : (
          <ul className="timeline">
            {tl.open.map((g) => (
              <li key={`${g.status}-${g.from}`} className={g.status} tabIndex={0}>
                {g.status} {g.from === g.to ? `#${g.from}` : `#${g.from} to #${g.to}`}, since {new Date(g.since).toISOString().replace("T", " ").slice(0, 19)} UTC
              </li>
            ))}
          </ul>
        )}
      </section>

      <section aria-labelledby="dead">
        <h2 id="dead">Dead letters</h2>
        {dead.length === 0 ? (
          <p>None.</p>
        ) : (
          <table>
            <thead><tr><th>Seq</th><th>Event</th><th>Entity</th><th>Attempts</th><th>Last result</th></tr></thead>
            <tbody>
              {dead.map((d) => (
                <tr key={d.seq}>
                  <td>{d.seq}</td>
                  <td>{d.event_id} ({d.event_type})</td>
                  <td>{d.entity_id} v{d.entity_version}</td>
                  <td>{d.attempts}</td>
                  <td>{d.last_status_code !== null ? `HTTP ${d.last_status_code}` : (d.last_error ?? "no attempt recorded")}</td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </section>

      <section aria-labelledby="replay">
        <h2 id="replay">Replay</h2>
        <ReplayPanel endpointId={id} />
      </section>
    </>
  );
}
