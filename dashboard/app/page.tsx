import { endpoints } from "../lib/api";
import { EndpointTable } from "./EndpointTable";

export const dynamic = "force-dynamic";

export default async function Home() {
  const rows = await endpoints();
  return (
    <>
      <h1>Endpoint health</h1>
      {rows.length === 0 ? <p>No endpoints yet.</p> : <EndpointTable rows={rows} />}
    </>
  );
}
