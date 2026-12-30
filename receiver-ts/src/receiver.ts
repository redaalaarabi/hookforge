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
  hasReceived(lane: string, seq: number): Promise<boolean>;
  saveCheckpoint(lane: string, highest: number, pending: Range[]): Promise<void>;
  loadCheckpoint(lane: string): Promise<{ highest: number; pending: Range[] } | undefined>;
}

export type Outcome = "processed" | "duplicate" | "checkpoint" | "bad_signature" | "bad_message";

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
   * "processed", "duplicate" and "checkpoint" mean reply 2xx; "bad_signature" 401; "bad_message" 400.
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

  /** Requests redelivery of everything missing; returns the ranges requested. */
  async repair(lane: string, request: (lane: string, ranges: Range[]) => Promise<void>): Promise<Range[]> {
    const m = await this.missing(lane);
    if (m.length > 0) await request(lane, m);
    return m;
  }
}

/** In-memory store. Rolls back by restoring a snapshot, which is enough to test the receiver logic. */
export class MemoryStore implements Store<Set<string>> {
  received = new Set<string>();
  checkpoints = new Map<string, { highest: number; pending: Range[] }>();

  async transaction<T>(fn: (tx: Set<string>) => Promise<T>): Promise<T> {
    const tx = new Set(this.received);
    const result = await fn(tx);
    this.received = tx;
    return result;
  }
  async insertReceived(tx: Set<string>, lane: string, seq: number): Promise<boolean> {
    const k = `${lane}:${seq}`;
    if (tx.has(k)) return false;
    tx.add(k);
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
