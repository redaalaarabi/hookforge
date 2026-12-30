"use client";
import { useState } from "react";

type Preview = { count: number; seqs: number[]; from: number; to: number };

/** Preview first. The confirm button only exists for the range that was previewed. */
export function ReplayPanel({ endpointId }: { endpointId: string }) {
  const [from, setFrom] = useState("");
  const [to, setTo] = useState("");
  const [preview, setPreview] = useState<Preview | null>(null);
  const [message, setMessage] = useState("");

  async function send(dryRun: boolean) {
    const res = await fetch("/api/replay", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ endpoint: endpointId, from: Number(from), to: Number(to), dry_run: dryRun }),
    });
    const body = await res.json();
    if (!res.ok) {
      setPreview(null);
      setMessage(`Error: ${body.error ?? res.status}`);
      return;
    }
    if (dryRun) {
      setPreview({ count: body.count, seqs: body.seqs, from: Number(from), to: Number(to) });
      setMessage(`${body.count} deliveries would be replayed.`);
    } else {
      setPreview(null);
      setMessage(`Queued ${body.count} deliveries for replay.`);
    }
  }

  const stale = preview !== null && (preview.from !== Number(from) || preview.to !== Number(to));
  return (
    <>
      <form onSubmit={(e) => { e.preventDefault(); void send(true); }}>
        <label>From sequence<input name="from" inputMode="numeric" required value={from} onChange={(e) => setFrom(e.target.value)} /></label>
        <label>To sequence<input name="to" inputMode="numeric" required value={to} onChange={(e) => setTo(e.target.value)} /></label>
        <button type="submit">Preview</button>
        {preview && preview.count > 0 && !stale && (
          <button type="button" onClick={() => void send(false)}>Replay {preview.count} deliveries</button>
        )}
      </form>
      <p role="status" aria-live="polite">{message}</p>
    </>
  );
}
