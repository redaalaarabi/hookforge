"use client";
import type { KeyboardEvent } from "react";
import type { EndpointHealth } from "../lib/api";

/** Each row's first cell is a link. ArrowUp and ArrowDown move focus between those links. */
export function EndpointTable({ rows }: { rows: EndpointHealth[] }) {
  function onKeyDown(e: KeyboardEvent<HTMLTableElement>) {
    if (e.key !== "ArrowDown" && e.key !== "ArrowUp") return;
    const links = Array.from(e.currentTarget.querySelectorAll<HTMLAnchorElement>("tbody a"));
    const i = links.indexOf(document.activeElement as HTMLAnchorElement);
    if (i < 0) return;
    e.preventDefault();
    links[Math.max(0, Math.min(links.length - 1, i + (e.key === "ArrowDown" ? 1 : -1)))].focus();
  }
  return (
    <table onKeyDown={onKeyDown}>
      <caption>Use the arrow keys to move between endpoints and Enter to open one.</caption>
      <thead>
        <tr><th>Endpoint</th><th>Circuit</th><th>Highest seq</th><th>Pending</th><th>In flight</th><th>Dead</th><th>Delivered</th></tr>
      </thead>
      <tbody>
        {rows.map((r) => (
          <tr key={r.id}>
            <td><a href={`/endpoints/${encodeURIComponent(r.id)}`}>{r.id}</a></td>
            <td><span className={`badge ${r.circuit}`}>{r.circuit}</span></td>
            <td>{r.highest_seq}</td>
            <td>{r.ready}</td>
            <td>{r.in_flight}</td>
            <td className={r.dead > 0 ? "dead" : undefined}>{r.dead}</td>
            <td>{r.done}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}
