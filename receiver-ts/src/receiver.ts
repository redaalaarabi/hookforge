import { verify } from "./signing.ts";

export type Range = [from: number, to: number];

export interface Message {
  eventId: string;
  type: string;
  lane: string;
  seq: number;
  entityId: string;
  entityVersion: number;
  data: unknown;
}

/**
 * Storage the receiver needs. insertReceived must run in the same database transaction as your side
 * effect, so both commit or neither does. MemoryStore below is for tests only.
 */
export interface Store<Tx> {
  transaction<T>(fn: (tx: Tx) => Promise<T>): Promise<T>;
  /** Returns false if (lane, seq) was already recorded. */
  insertReceived(tx: Tx, lane: string, seq: number, eventId: string): Promise<boolean>;
  /** Stores version for the entity if it is higher than the stored one. Returns false when the stored version is equal or higher. */
  advanceVersion(tx: Tx, entityId: string, version: number): Promise<boolean>;
  hasReceived(lane: string, seq: number): Promise<boolean>;
  saveCheckpoint(lane: string, highest: number, pending: Range[]): Promise<void>;
  loadCheckpoint(lane: string): Promise<{ highest: number; pending: Range[] } | undefined>;
}

export type Outcome = "processed" | "duplicate" | "stale" | "checkpoint" | "bad_signature" | "bad_message";

const MAX_RANGES_PER_REQUEST = 100;
const MAX_SEQUENCES_PER_REQUEST = 10_000;

function batches(ranges: Range[]): Range[][] {
  const out: Range[][] = [];
  let batch: Range[] = [];
  let size = 0;
  for (const [start, end] of ranges) {
    let from = start;
    while (from <= end) {
      if (batch.length === MAX_RANGES_PER_REQUEST || size === MAX_SEQUENCES_PER_REQUEST) {
        out.push(batch);
        batch = [];
        size = 0;
      }
      const to = Math.min(end, from + (MAX_SEQUENCES_PER_REQUEST - size) - 1);
      batch.push([from, to]);
      size += to - from + 1;
      from = to + 1;
    }
  }
  if (batch.length > 0) out.push(batch);
  return out;
}

export class Receiver<Tx> {
  private store: Store<Tx>;
  private secrets: string[];
  private toleranceSeconds: number;

  constructor(store: Store<Tx>, secrets: string[], toleranceSeconds = 300) {
    this.store = store;
    this.secrets = secrets;
    this.toleranceSeconds = toleranceSeconds;
  }

  /**
   * "processed", "duplicate", "stale" and "checkpoint" mean reply 2xx; "bad_signature" 401; "bad_message" 400.
   * If the effect throws, nothing is recorded and the error propagates (reply 5xx).
   */
  async handle(headers: Record<string, string | undefined>, body: string, effect: (tx: Tx, m: Message) => Promise<void>): Promise<Outcome> {
    if (!verify(this.secrets, headers, body, this.toleranceSeconds)) return "bad_signature";
    let n: any;
    try {
      n = JSON.parse(body);
    } catch {
      return "bad_message";
    }
    if (n?.type === "hookforge.checkpoint") {
      await this.store.saveCheckpoint(n.lane, n.highest_assigned, n.pending ?? []);
      return "checkpoint";
    }
    if (typeof n?.seq !== "number" || typeof n?.lane !== "string") return "bad_message";
    const m: Message = { eventId: n.event_id, type: n.type, lane: n.lane, seq: n.seq, entityId: n.entity_id, entityVersion: n.entity_version, data: n.data };
    return this.store.transaction(async (tx) => {
      if (!(await this.store.insertReceived(tx, m.lane, m.seq, m.eventId))) return "duplicate" as const;
      // A late or replayed request with an older entity version must not overwrite newer state.
      if (!(await this.store.advanceVersion(tx, m.entityId, m.entityVersion))) return "stale" as const;
      await effect(tx, m);
      return "processed" as const;
    });
  }

  /** missing = assigned - received - pending, from the latest checkpoint for the lane. */
  async missing(lane: string): Promise<Range[]> {
    const cp = await this.store.loadCheckpoint(lane);
    if (!cp) return [];
    const out: Range[] = [];
    for (let s = 1; s <= cp.highest; s++) {
      if (cp.pending.some(([a, b]) => s >= a && s <= b)) continue;
      if (await this.store.hasReceived(lane, s)) continue;
      const last = out[out.length - 1];
      if (last && last[1] === s - 1) last[1] = s;
      else out.push([s, s]);
    }
    return out;
  }

  /**
   * Requests redelivery of everything missing; returns the ranges requested. request is called once per batch,
   * each batch within the sender's limits for one redeliver request.
   */
  async repair(lane: string, request: (lane: string, ranges: Range[]) => Promise<void>): Promise<Range[]> {
    const m = await this.missing(lane);
    for (const batch of batches(m)) await request(lane, batch);
    return m;
  }
}

type MemTx = { received: Set<string>; versions: Map<string, number> };

/** In-memory store. Rolls back by restoring a snapshot, which is enough to test the receiver logic. */
export class MemoryStore implements Store<MemTx> {
  received = new Set<string>();
  versions = new Map<string, number>();
  checkpoints = new Map<string, { highest: number; pending: Range[] }>();

  async transaction<T>(fn: (tx: MemTx) => Promise<T>): Promise<T> {
    const tx = { received: new Set(this.received), versions: new Map(this.versions) };
    const result = await fn(tx);
    this.received = tx.received;
    this.versions = tx.versions;
    return result;
  }
  async insertReceived(tx: MemTx, lane: string, seq: number): Promise<boolean> {
    const k = `${lane}:${seq}`;
    if (tx.received.has(k)) return false;
    tx.received.add(k);
    return true;
  }
  async advanceVersion(tx: MemTx, entityId: string, version: number): Promise<boolean> {
    if ((tx.versions.get(entityId) ?? -Infinity) >= version) return false;
    tx.versions.set(entityId, version);
    return true;
  }
  async hasReceived(lane: string, seq: number): Promise<boolean> {
    return this.received.has(`${lane}:${seq}`);
  }
  async saveCheckpoint(lane: string, highest: number, pending: Range[]): Promise<void> {
    const cur = this.checkpoints.get(lane);
    if (!cur || cur.highest <= highest) this.checkpoints.set(lane, { highest, pending });
  }
  async loadCheckpoint(lane: string) {
    return this.checkpoints.get(lane);
  }
}
