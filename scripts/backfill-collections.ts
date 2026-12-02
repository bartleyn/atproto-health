/**
 * Replay Jetstream for newly tracked collections into activity.collection_activity.
 *
 * Bounds are [start, end) in Jetstream time_us. Upserts ADD to event_count, so never
 * overlap a window the live collector already covered for these collections.
 *
 * Usage:
 *   npx tsx --env-file .env scripts/backfill-collections.ts \
 *     --collections "org.atgrp.*,fit.jogga.*" [--start-us N] [--end-us N] [--dry-run]
 *   --start-us defaults to 7 days ago (Jetstream clamps to its oldest event, ~36h).
 *   --end-us defaults to now.
 */
import WebSocket from "ws";
import sql from "../src/lib/db/pg";

const RELAY = "wss://jetstream2.us-east.bsky.network/subscribe";
const CHUNK = 10_000;
const STALL_MS = 60_000;

const args = process.argv.slice(2);
const arg = (name: string) => { const i = args.indexOf(name); return i >= 0 ? args[i + 1] : undefined; };

const collections = (arg("--collections") ?? "").split(",").map(s => s.trim()).filter(Boolean);
if (collections.length === 0) throw new Error("--collections is required");
const startUs = Number(arg("--start-us") ?? (Date.now() - 7 * 86400e3) * 1000);
const endUs = Number(arg("--end-us") ?? Date.now() * 1000);
const dryRun = args.includes("--dry-run");
if (!(startUs < endUs)) throw new Error(`start ${startUs} must be before end ${endUs}`);

const counts = new Map<string, number>();
let cursor = startUs;
let firstUs = 0;
let events = 0;

function replay(): Promise<void> {
  return new Promise((resolve, reject) => {
    const params = collections.map(c => `wantedCollections=${encodeURIComponent(c)}`).join("&");
    const ws = new WebSocket(`${RELAY}?${params}&cursor=${cursor}`);
    let done = false;
    let stall = setTimeout(() => ws.terminate(), STALL_MS);

    ws.on("message", (data: Buffer) => {
      clearTimeout(stall);
      stall = setTimeout(() => ws.terminate(), STALL_MS);
      const evt = JSON.parse(data.toString());
      if (evt.time_us >= endUs) { done = true; ws.close(); return; }
      cursor = evt.time_us;
      if (!firstUs) firstUs = evt.time_us;
      if (evt.kind !== "commit" || evt.commit.operation !== "create") return;
      const date = new Date(evt.time_us / 1000).toISOString().slice(0, 10);
      const key = `${evt.commit.collection}|${evt.did}|${date}`;
      counts.set(key, (counts.get(key) ?? 0) + 1);
      if (++events % 50_000 === 0) console.log(`[backfill] ${events.toLocaleString()} creates, at ${new Date(cursor / 1000).toISOString()}`);
    });
    ws.on("close", () => { clearTimeout(stall); done ? resolve() : reject(new Error("socket closed before end")); });
    ws.on("error", err => console.error("[backfill] ws error:", err.message));
  });
}

async function main() {
  // Reconnect from the last seen cursor until end is reached; resuming at cursor re-delivers
  // that one microsecond, which is negligible against per-day counts.
  for (let attempt = 0; ; attempt++) {
    try { await replay(); break; }
    catch (err) {
      if (attempt >= 5) throw err;
      console.warn(`[backfill] ${(err as Error).message}; reconnecting from ${cursor}`);
      await new Promise(r => setTimeout(r, 5_000));
    }
  }

  console.log(`[backfill] window ${new Date(firstUs / 1000).toISOString()} → ${new Date(endUs / 1000).toISOString()}: ${events.toLocaleString()} creates, ${counts.size.toLocaleString()} rows`);
  const byCollection = new Map<string, number>();
  for (const [key, n] of counts) { const c = key.split("|")[0]; byCollection.set(c, (byCollection.get(c) ?? 0) + n); }
  console.table([...byCollection].sort((a, b) => b[1] - a[1]).map(([collection, creates]) => ({ collection, creates })));

  if (!dryRun) {
    const rows = [...counts].map(([key, event_count]) => {
      const [collection, did, date] = key.split("|");
      return { collection, did, date, event_count };
    });
    for (let i = 0; i < rows.length; i += CHUNK) {
      await sql`
        INSERT INTO activity.collection_activity ${sql(rows.slice(i, i + CHUNK), "collection", "did", "date", "event_count")}
        ON CONFLICT (collection, did, date) DO UPDATE SET
          event_count = collection_activity.event_count + EXCLUDED.event_count
      `;
    }
    console.log(`[backfill] upserted ${rows.length.toLocaleString()} rows; next gap fill starts at --start-us ${endUs}`);
  }
  await sql.end();
}

main().catch(err => { console.error(err); process.exit(1); });
