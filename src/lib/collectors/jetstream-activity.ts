/**
 * Long-running Jetstream collector that tracks:
 *   1. Daily account activity (did_activity_daily) — one row per (did, date), bitmask of collections used + post_count
 *   2. Delete events (delete_events_daily) — daily counts by event type (incl. identity events)
 *   2b. Per-DID post deletes (post_deletes_daily) — app.bsky.feed.post deletes per (did, date)
 *   2c. Post delete events (post_delete_events) — one row per post delete with the post's
 *       TID creation time, for age-at-deletion. Disable with CAPTURE_POST_DELETE_EVENTS=0.
 *   2d. Post edit events (post_edit_events) — one row per post update; the edited text goes
 *       to the scorer with edited=true. Disable with CAPTURE_POST_EDIT_EVENTS=0.
 *   3. Starter pack joins (starterpack_joins_daily)
 *   4. Per-DID language usage (did_langs)
 *   5. Non-bsky collection activity (collection_activity) — event counts per (collection, DID)
 *      for any collection outside app.bsky.* and chat.bsky.*
 *   6. Profile records (profile_records + profile_field_history) — avatar/banner blob CIDs,
 *      display name, bio. Captured for entity resolution: a blob CID is a content hash, so
 *      an identical avatar CID on two accounts means the same image bytes were uploaded to
 *      both repos. Unlike every other tracker here, this one also listens to `update`
 *      operations — a profile record is created once and edited thereafter, so creates
 *      alone would miss almost every profile change on an existing account.
 *
 * Subscribes to a curated wantedCollections list: all bitmask collections + a few extra
 * app.bsky collections + known non-bsky appviews.
 * Unfiltered subscription (no wantedCollections) overwhelms Node's event loop at ~30-50K events/sec.
 * Add new non-bsky collections to THIRD_PARTY_COLLECTIONS as new appviews are discovered.
 *
 * Safety flags:
 *   --no-collection-tracking          disable collection_activity writes entirely
 *   --max-collection-rows <N>         pause collection_activity writes once table exceeds N rows
 *                                     (default: 5_000_000; re-checked each flush)
 *   --no-scoring                      disable post scoring + GCS upload entirely
 *   --min-toxicity <float>            only upload posts where toxicity >= value (default: 0)
 *   --scorer-interval <seconds>       how often to flush scored posts to GCS (default: 300)
 *
 * Env vars for post scorer:
 *   TOXIC_API_URL      Fly.io API base URL (default: https://toxic-cicd.fly.dev)
 *   GCS_SCORED_BUCKET  GCS bucket (default: tox-labeled-data)
 *   GCS_ROLLED_PREFIX  Object prefix for rolled .jsonl.gz parts (default: scored/)
 *
 * Usage:
 *   npm run collect:activity
 *   npm run collect:activity -- --retention-days 90   (opt in to pruning; off by default)
 *   npm run collect:activity -- --no-collection-tracking
 *   npm run collect:activity -- --max-collection-rows 1000000
 *   npm run collect:activity -- --no-scoring
 *   npm run collect:activity -- --min-toxicity 0.5
 */

import WebSocket from "ws";
import { createHash } from "crypto";
import type { Sql, TransactionSql } from "postgres";
import sql from "../db/pg";

import { bufferPost, flushScorer, scorerShutdown } from "./post-scorer";
import { edgesFromEvent, type EdgeRow, type CommitEvent } from "./edge-capture";
import { ParquetPartsSink } from "./edge-sinks";
import { tidToDate } from "./tid";
import { existsSync } from "node:fs";
import path from "node:path";

// Transaction handle carrying the pool's custom types (bigint), so ${BigInt(...)} still typechecks.
type Tx = TransactionSql<typeof sql extends Sql<infer T> ? T : never>;

// Bitmask assignments for activity_types column.
// Bits 13+ are synthetic — derived from record content, not the collection name alone.
const ACTIVITY_BITS: Record<string, number> = {
  "app.bsky.feed.post":           1 << 0,   //    1
  "app.bsky.feed.like":           1 << 1,   //    2
  "app.bsky.feed.repost":         1 << 2,   //    4
  "app.bsky.graph.follow":        1 << 3,   //    8
  "app.bsky.graph.block":         1 << 4,   //   16
  "app.bsky.graph.listitem":      1 << 5,   //   32
  "app.bsky.graph.listblock":     1 << 6,   //   64
  "app.bsky.graph.list":          1 << 7,   //  128
  "app.bsky.feed.threadgate":     1 << 8,   //  256
  "app.bsky.feed.generator":      1 << 9,   //  512
  "app.bsky.graph.starterpack":   1 << 10,  // 1024
  "app.bsky.actor.profile":       1 << 11,  // 2048
  "chat.bsky.actor.declaration":  1 << 12,  // 4096
};
const BIT_REPLIED = 1 << 13;  //  8192 — posted a reply (post.reply is set)
const BIT_QUOTED  = 1 << 14;  // 16384 — posted a quote (post.embed is app.bsky.embed.record or recordWithMedia)

// Third-party/appview namespaces to subscribe to via prefix matching (namespace.*).
// All matching events are tracked in collection_activity (keyed by exact collection name).
// Add new namespaces here as appviews grow; source new ones from delete_events_daily.
const THIRD_PARTY_PREFIXES = [
  "chat.bsky.*",                      // Bluesky DMs (non-declaration events)
  "com.whtwnd.*",                     // WhiteWind blog
  "fyi.unravel.*",                    // Frontpage link aggregator
  "org.tangled.*",                    // Tangled git forge
  "xyz.opnshelf.*",                   // OpenShelf media tracking
  "xyz.statusphere.*",                // Statusphere status updates
  "social.kibun.*",                   // Kibun status
  "social.grain.*",                   // Grain photography
  "social.craftsky.*",                // CraftSky
  "social.popfeed.*",                 // Popfeed
  "org.titlegraph.*",                 // Titlegraph
  "place.stream.*",                   // place.stream
  "site.standard.*",                  // site.standard
  "site.mochott.*",                   // Mochott
  "cx.vmx.*",                         // vmx
  "games.gamesgamesgamesgames.*",     // Games
  "fm.teal.*",                        // Teal music
  "jp.5leaf.*",                       // 5leaf
  "blue.moji.*",                      // Moji custom emoji
  "blue.flashes.*",                   // Flashes
  "community.lexicon.*",              // community lexicon (calendar, etc.)
  "net.shino3.*",                     // Trailcast
  "net.anisota.*",                    // Anisota
  "land.atlink.*",                    // Atlink
  "blog.pckt.*",                      // Pckt blog
  "bio.lexicons.*",                   // bio.lexicons
  "app.tomarigi.*",                   // Tomarigi
  "id.sifa.*",                        // Sifa
  "io.zzstoatzz.*",                   // zzstoatzz
  "app.rocksky.*",                    // Rocksky music scrobbling
  "uk.skyblur.*",                     // Skyblur social
  "network.cosmik.*",                 // Cosmik social
  "net.wafrn.*",                      // WAFRN fediverse bridge
  "garden.goals.*",                   // Goal tracker
  "at.margin.*",                      // Margin notes/collections
  "buzz.bookhive.*",                  // BookHive book tracking
  "dev.radl.*",                       // Radl goals/planning
  "space.roomy.*",                    // Roomy spaces
  "pub.leaflet.*",                    // Leaflet documents
  "com.puzzmo.*",                     // Puzzmo game streaks
  "blue.trilinesat.*",                // Trilinesat
  "app.offprint.*",                   // Offprint
  "store.lexicon.*",                  // ATStore
  "store.tz2at.*",                    // tz2at
  "actor.rpg.*",                      // RPG Actor
  "social.mu.*",                      // Mu social
  "app.certified.*",                  // Certified app
  "app.studynext.*",                  // Study next
  "dev.cocore.*",                     // Cocore distributed AI
  "tech.transparencia.*",             // Transparencia Tech News
  "community.gifthood.*",             // gifthood
  "com.bsky38.*",                     // Bsky38
  "tech.scios.*",                     // Scios rrgi graph
  "is.currents.*",                    // Currents feed saves
  "at.podping.*",                     // Podping podcast updates
  "town.delve.*",                     // Delve social
  "net.atmowx.*",                     // Atmowx weather observations
  "at.adsb.*",                        // ADS-B flight records
  "cc.lefht.*",                       // lefht mesh sightings
  "com.atproto.*",                    // atproto core records (lexicon.schema, repo.registration)
  "com.germnetwork.*",                // Germ E2EE messaging declarations
  "social.pinksky.*",                 // Pinksky
  "so.sprk.*",                        // Spark short video
  "org.hypercerts.*",                 // Hypercerts
  "org.atgrp.*",                      // atgrp groups/membership/moderation
  "quest.cozysky.*",                  // Cozysky
  "net.olamaelcu.*",                  // olamaelcu (high-churn, few DIDs)
  "online.witchzfy.*",                // witchzfy
  "fit.jogga.*",                      // Jogga fitness
  "party.whey.*",                     // whey.party
  "ca.astronomi.*",                   // astronomi
  "app.booksky.*",                    // Booksky
];

// app.bsky collections subscribed without a bitmask bit
const EXTRA_BSKY_COLLECTIONS = [
  "app.bsky.labeler.service",         // Labeler declarations
  "app.bsky.actor.status",            // Live-now status
  "app.bsky.actor.link",              // Profile links (referenced from profile.links[])
];

const WANTED_COLLECTIONS = [
  ...Object.keys(ACTIVITY_BITS),
  ...EXTRA_BSKY_COLLECTIONS,
  ...THIRD_PARTY_PREFIXES,
];
const COLLECTION_PARAMS = WANTED_COLLECTIONS.map(c => `wantedCollections=${encodeURIComponent(c)}`).join("&");

// All four official Jetstream relays — cursor is compatible across all of them.
// On disconnect we round-robin to the next one so a single relay outage doesn't stall us.
const JETSTREAM_RELAYS = [
  "wss://jetstream1.us-east.bsky.network/subscribe",
  "wss://jetstream2.us-east.bsky.network/subscribe",
  "wss://jetstream1.us-west.bsky.network/subscribe",
  "wss://jetstream2.us-west.bsky.network/subscribe",
];

let relayIdx = 0;

const FLUSH_INTERVAL_MS  = 60 * 1000;
const RECONNECT_DELAY_MS = 5_000;
// During backfill, events arrive faster than the timer fires. Flush when the three
// largest buffers exceed this combined entry count to keep heap pressure bounded.
const BUFFER_FLUSH_THRESHOLD = 200_000;

const args = process.argv.slice(2);
const retentionIdx = args.indexOf("--retention-days");
// Retention is OFF by default. These tables are the only long-run history of
// daily activity, and the prune below silently deletes anything backfilled from
// the legacy sqlite archive. Pass --retention-days N (N > 0) to re-enable it.
const RETENTION_DAYS = retentionIdx >= 0 ? parseInt(args[retentionIdx + 1], 10) : 0;
const backfillIdx = args.indexOf("--backfill-hours");
const BACKFILL_HOURS = backfillIdx >= 0 ? parseInt(args[backfillIdx + 1], 10) : null;
const NO_COLLECTION_TRACKING = args.includes("--no-collection-tracking");
const maxCollectionRowsIdx = args.indexOf("--max-collection-rows");
const MAX_COLLECTION_ROWS = maxCollectionRowsIdx >= 0 ? parseInt(args[maxCollectionRowsIdx + 1], 10) : 5_000_000;
const scorerIntervalIdx = args.indexOf("--scorer-interval");
const SCORER_FLUSH_INTERVAL_MS = (scorerIntervalIdx >= 0 ? parseInt(args[scorerIntervalIdx + 1], 10) : 300) * 1000;

// Edge capture: land the raw directed edges (follow/block/repost/like/reply/quote) the stream
// already carries as a compact, append-only Parquet dataset on the external drive, to feed weekly
// incremental ER. Best-effort: a miniext outage logs and is skipped, never blocking the cursor or
// crashing the activity pipeline (the quarterly snapshot scan is the correctness backstop).
// Opt-in (CAPTURE_EDGES=1): ~22K edges/min is ~1 GB/day of Parquet.
const EDGES_DIR = process.env.EDGES_DIR ?? "/Volumes/miniext/edges";
const CAPTURE_EDGES = process.env.CAPTURE_EDGES === "1";        // default off
const CAPTURE_LIKES = process.env.CAPTURE_LIKES !== "0";        // default on; likes ≈71% of edges
// High firehose volume (~22K edges/min): bin-pack ~200K rows / 5 min per part, compact daily.
let edgeSink: ParquetPartsSink | null = null;
const edgeRowBuffer: EdgeRow[] = [];
let edgeDay = new Date().toISOString().slice(0, 10);           // UTC day, for rollover compaction
let totalEdgesFlushed = 0;

// Activity buffer: "did|date" → bitmask of activity_types seen
const activityBuffer = new Map<string, number>();
// Post count buffer: "did|date" → posts created
const postCountBuffer = new Map<string, number>();

// Delete buffer: "date|event_type" → count
const deleteBuffer = new Map<string, number>();

// Per-DID post-delete buffer: "did|date" → count (app.bsky.feed.post deletes only).
// delete_events_daily only keeps aggregate-by-collection counts; this attributes
// post deletes to the account doing them so we can see who deletes posts.
const postDeleteBuffer = new Map<string, number>();

// Per-event post deletes for post_delete_events; append-only. On by default (~200K rows/day).
const CAPTURE_POST_DELETE_EVENTS = process.env.CAPTURE_POST_DELETE_EVENTS !== "0";
type PostDeleteEvent = { did: string; rkey: string; post_created_at: Date | null; deleted_at: Date };
const postDeleteEventBuffer: PostDeleteEvent[] = [];

// Per-event post edits for post_edit_events; append-only. On by default (~20K rows/day).
const CAPTURE_POST_EDIT_EVENTS = process.env.CAPTURE_POST_EDIT_EVENTS !== "0";
type PostEditEvent = { did: string; rkey: string; cid: string; post_created_at: Date | null; edited_at: Date };
const postEditEventBuffer: PostEditEvent[] = [];

// Starter pack join buffer: "starterpack_uri|date" → count
const starterpackBuffer = new Map<string, number>();

// Lang buffer: "did|lang" → post count (posts in that language by that DID this flush window)
const langBuffer = new Map<string, number>();
// Lang stats buffer: date → { total posts, tagged posts } for this flush window
const langStatsBuffer = new Map<string, { total: number; tagged: number }>();

// Collection buffer: "collection|did|date" → event count (non-bsky/non-chat-bsky creates only)
const collectionBuffer = new Map<string, number>();
let collectionTrackingPaused = NO_COLLECTION_TRACKING;

// Profile buffer: APPEND-ONLY list of observed app.bsky.actor.profile versions.
// Not keyed by DID — rotation is the entity-resolution signal, so every distinct version
// is kept rather than collapsed to latest state. Records are whole-document, so a field
// missing from a newer version means the user removed it.
type ProfileRow = {
  did: string;
  observed_at: Date;
  operation: string;
  source: string;
  display_name: string | null;
  description: string | null;
  avatar_cid: string | null;
  banner_cid: string | null;
  joined_via_starterpack_uri: string | null;
  pinned_post_uri: string | null;
  self_labels: string[] | null;
  record_created_at: Date | null;
  content_hash: string;
};
const profileBuffer: ProfileRow[] = [];

// did → content_hash of the last version we appended. Clients (and PDS rewrites) re-emit
// byte-identical profile records; without this every rewrite would add a duplicate row.
// Bounded so a long-running process can't grow it without limit — profile events run
// ~18-20K/day network-wide, so this stays small in practice.
//
// Two generations, not one map we clear: keys accumulate per distinct DID, so the cap is
// reachable in a few weeks, and a plain clear() would make the next event for EVERY did
// look new and append a burst of duplicate rows. On overflow the current map is retired to
// `olderProfileHash` and still consulted for reads, so dedupe survives the rollover at a
// bounded 2x memory.
let recentProfileHash = new Map<string, string>();
let olderProfileHash = new Map<string, string>();
const LAST_PROFILE_HASH_MAX = 200_000;

// Feed generator buffer: uri → { creatorDid, displayName, description, serviceDid, firstSeen }
const feedGenBuffer = new Map<string, { creatorDid: string; displayName: string | null; description: string | null; serviceDid: string | null; firstSeen: string; skyfeedBuilder: unknown }>();
// Feed generator deletes: set of URIs that received a delete event this flush window
const feedGenDeleteBuffer = new Set<string>();
// Feed like buffer: "feed_uri|date" → count (only likes targeting a feed generator)
const feedLikeBuffer = new Map<string, number>();
// Feed like edges: "feed_uri|liker_did" → like createdAt. Keeps the user dimension the
// daily counter throws away, so feeds.feed_likes stays current after the historical
// getLikes backfill. Map (not Set) so a repeat within a flush window collapses to one row.
const feedLikeEdgeBuffer = new Map<string, { createdAt: string; rkey: string }>();
// "liker_did|rkey" → feed_uri for every feed like we hold an rkey for, so an unlike (a
// delete naming only did + rkey) can be matched without querying PG for every like delete.
const feedLikeKeys = new Map<string, string>();
// Unlikes to apply: "feed_uri|liker_did" (the edge PK)
const feedUnlikeBuffer = new Set<string>();

// Guard so a single pressure flush is in-flight at a time
let pressureFlushPending = false;

// did:web PDS discovery: DIDs seen in the stream that need did document resolution
const didWebSeen = new Set<string>();
// Cache of DIDs we've already successfully resolved so we don't re-hit them every flush
const didWebResolved = new Set<string>();

let lastCursor = 0;
let totalActivityFlushed = 0;
let totalDeletesFlushed = 0;
let totalPostDeletesFlushed = 0;
let totalStarterpackFlushed = 0;
let totalLangDIDsFlushed = 0;
let totalCollectionsFlushed = 0;
let totalFeedGensFlushed = 0;
let totalFeedLikesFlushed = 0;
let totalProfilesFlushed = 0;
let totalEvents = 0;

// Resolve a did:web DID document and return the #atproto_pds service endpoint.
// did:web:example.com → https://example.com/.well-known/did.json
// did:web:example.com:path:seg → https://example.com/path/seg/did.json
async function resolveDidWebPds(did: string): Promise<string | null> {
  try {
    const encoded = did.slice("did:web:".length);
    const parts = encoded.split(":");
    const host = decodeURIComponent(parts[0]);
    const docPath = parts.length > 1
      ? parts.slice(1).map(decodeURIComponent).join("/") + "/did.json"
      : ".well-known/did.json";
    const url = `https://${host}/${docPath}`;
    const res = await fetch(url, { signal: AbortSignal.timeout(5000) });
    if (!res.ok) return null;
    const doc = await res.json() as { service?: { id: string; serviceEndpoint: string }[] };
    return doc?.service?.find(s => s.id === "#atproto_pds")?.serviceEndpoint ?? null;
  } catch {
    return null;
  }
}

// Resolve any newly-seen did:web DIDs and write discovered PDS URLs to plc.did_web_pds.
// Runs async alongside each flush; does not block the main event loop.
async function resolveAndStoreDidWebs() {
  if (didWebSeen.size === 0) return;

  const toResolve = [...didWebSeen].filter(d => !didWebResolved.has(d));
  didWebSeen.clear();
  if (toResolve.length === 0) return;

  const stored = await sql<{ did: string }[]>`SELECT did FROM plc.did_web_pds WHERE pds_url IS NOT NULL`;
  const alreadyStored = new Set(stored.map(r => r.did));
  const fresh = toResolve.filter(d => !alreadyStored.has(d));
  for (const d of alreadyStored) didWebResolved.add(d);
  if (fresh.length === 0) return;

  const CONCURRENCY = 5;
  let discovered = 0;
  for (let i = 0; i < fresh.length; i += CONCURRENCY) {
    const batch = fresh.slice(i, i + CONCURRENCY);
    const results = await Promise.all(batch.map(async did => ({ did, pds_url: await resolveDidWebPds(did) })));
    await sql`
      INSERT INTO plc.did_web_pds ${sql(results.map(r => ({
        did: r.did, pds_url: r.pds_url,
        first_seen: new Date(), last_seen: new Date(), resolved_at: new Date(),
      })))}
      ON CONFLICT (did) DO UPDATE SET
        pds_url     = COALESCE(EXCLUDED.pds_url, plc.did_web_pds.pds_url),
        last_seen   = EXCLUDED.last_seen,
        resolved_at = CASE WHEN EXCLUDED.pds_url IS NOT NULL THEN EXCLUDED.resolved_at ELSE plc.did_web_pds.resolved_at END
    `;
    for (const { did, pds_url } of results) {
      if (pds_url) { didWebResolved.add(did); discovered++; }
    }
  }

  if (discovered > 0) {
    console.log(`[activity] Discovered ${discovered} new did:web PDS${discovered > 1 ? "es" : ""} (${fresh.length} DIDs resolved)`);
  }
}

// Extract the CID from a lexicon blob. Jetstream emits the current form
//   { $type: "blob", ref: { $link: "bafkrei..." }, mimeType, size }
// but legacy records still carry the pre-blob-migration form { cid, mimeType }.
// The CID is a content hash — the same image uploaded to two repos yields the same
// string, which is exactly what makes it an entity-resolution key.
function blobCid(blob: unknown): string | null {
  if (!blob || typeof blob !== "object") return null;
  const b = blob as { ref?: { $link?: unknown }; cid?: unknown };
  const link = b.ref?.$link ?? b.cid;
  return typeof link === "string" && link.length > 0 ? link : null;
}

// Postgres TEXT can't hold U+0000 ("invalid byte sequence for encoding UTF8: 0x00"), and one
// such value fails the whole flush transaction. Records are user-controlled, so strip it.
function stripNul(s: string): string {
  return s.includes("\u0000") ? s.replace(/\u0000/g, "") : s;
}

// Drop U+0000 from every string in a JSON value (jsonb rejects it) without touching escapes.
function stripNulDeep(v: unknown): unknown {
  if (typeof v === "string") return stripNul(v);
  if (Array.isArray(v)) return v.map(stripNulDeep);
  if (v && typeof v === "object") {
    return Object.fromEntries(Object.entries(v).map(([k, x]) => [stripNul(k), stripNulDeep(x)]));
  }
  return v;
}

// Buffer one feed generator record (create or update).
function recordFeedGen(did: string, rkey: string, record: Record<string, unknown> | undefined, date: string) {
  const str = (v: unknown) => (typeof v === "string" ? stripNul(v) : null);
  const builder = record?.skyfeedBuilder;
  feedGenBuffer.set(`at://${did}/app.bsky.feed.generator/${rkey}`, {
    creatorDid:     did,
    displayName:    str(record?.displayName),
    description:    str(record?.description),
    serviceDid:     typeof record?.did === "string" ? record.did : null,
    firstSeen:      date,
    skyfeedBuilder: builder && typeof builder === "object" ? stripNulDeep(builder) : null,
  });
}

function asString(v: unknown, maxLen: number): string | null {
  if (typeof v !== "string") return null;
  const t = stripNul(v).trim();
  return t.length > 0 ? t.slice(0, maxLen) : null;
}

// Buffer one app.bsky.actor.profile version. Called for both `create` and `update`
// commits — the record is the full document either way. Appends rather than replaces;
// only a byte-identical repeat of the version we last appended is skipped.
function recordProfile(did: string, record: Record<string, unknown> | undefined, operation: string) {
  if (!record) return;

  const labels = record.labels as { values?: { val?: unknown }[] } | undefined;
  const selfLabels = Array.isArray(labels?.values)
    ? labels.values.map(v => v?.val).filter((v): v is string => typeof v === "string").map(stripNul)
    : [];
  const createdAt = asString(record.createdAt, 64);
  const parsedCreatedAt = createdAt ? new Date(createdAt) : null;

  const displayName = asString(record.displayName, 640);
  const description = asString(record.description, 2560);
  const avatarCid   = blobCid(record.avatar);
  const bannerCid   = blobCid(record.banner);
  const starterPack = asString((record.joinedViaStarterPack as { uri?: unknown })?.uri, 512);
  const pinnedPost  = asString((record.pinnedPost as { uri?: unknown })?.uri, 512);

  // Hash the identity-bearing fields only. pinnedPost changes constantly and says nothing
  // about who runs the account, so including it would append a row on every pin change.
  // NUL-joined, not space-joined: these fields contain spaces, so a space separator would make
  // {name:"a b", bio:"c"} and {name:"a", bio:"b c"} hash identically, and a real edit that
  // shifted a word across the name/bio boundary would be silently dropped as a no-op.
  // Written as a backslash-u escape, never a raw NUL byte — a literal NUL in the source makes
  // grep, diff, and most editors treat this whole file as binary.
  const contentHash = createHash("md5")
    .update([displayName, description, avatarCid, bannerCid, starterPack, selfLabels.join(",")].join("\u0000"))
    .digest("hex");

  if (recentProfileHash.get(did) === contentHash || olderProfileHash.get(did) === contentHash) return;
  if (recentProfileHash.size >= LAST_PROFILE_HASH_MAX) {
    olderProfileHash = recentProfileHash;
    recentProfileHash = new Map();
  }
  recentProfileHash.set(did, contentHash);

  profileBuffer.push({
    did,
    observed_at:                new Date(),
    operation,
    source:                     "jetstream",
    display_name:               displayName,
    description,
    avatar_cid:                 avatarCid,
    banner_cid:                 bannerCid,
    joined_via_starterpack_uri: starterPack,
    pinned_post_uri:            pinnedPost,
    self_labels:                selfLabels.length > 0 ? selfLabels : null,
    // Clients set createdAt inconsistently and sometimes garble it; keep only sane dates.
    record_created_at:          parsedCreatedAt && !Number.isNaN(parsedCreatedAt.getTime())
                                  ? parsedCreatedAt : null,
    content_hash:               contentHash,
  });
}

// Snapshot all in-memory buffers and clear them. Synchronous — call this at the top
// of flush() so new incoming events accumulate in fresh buffers while we write to PG.
// Collection row-count check is done async before this call in flush().
function snapshotBuffers() {
  const snapshot = {
    activityRows:    [...activityBuffer.entries()],
    postCountRows:   [...postCountBuffer.entries()],
    deleteRows:      [...deleteBuffer.entries()],
    postDeleteRows:  [...postDeleteBuffer.entries()],
    postDeleteEvents: postDeleteEventBuffer.splice(0),
    postEditEvents:   postEditEventBuffer.splice(0),
    starterpackRows: [...starterpackBuffer.entries()],
    langRows:        [...langBuffer.entries()],
    langStatsRows:   [...langStatsBuffer.entries()],
    collectionRows:  collectionTrackingPaused ? [] : [...collectionBuffer.entries()],
    profileRows:     profileBuffer.splice(0, profileBuffer.length),
    feedGenRows:     [...feedGenBuffer.entries()],
    feedGenDeletes:  [...feedGenDeleteBuffer],
    feedLikeRows:    [...feedLikeBuffer.entries()],
    feedLikeEdges:   [...feedLikeEdgeBuffer.entries()],
    feedUnlikes:     [...feedUnlikeBuffer],
    edgeRows:        edgeRowBuffer.splice(0),     // append-only edge events since last flush
    cursorToSave:    lastCursor,
  };
  activityBuffer.clear();
  postCountBuffer.clear();
  deleteBuffer.clear();
  postDeleteBuffer.clear();
  starterpackBuffer.clear();
  langBuffer.clear();
  langStatsBuffer.clear();
  collectionBuffer.clear();
  feedGenBuffer.clear();
  feedGenDeleteBuffer.clear();
  feedLikeBuffer.clear();
  feedLikeEdgeBuffer.clear();
  feedUnlikeBuffer.clear();
  return snapshot;
}

// Put a failed flush's snapshot back into the live buffers so the next flush retries it.
// Without this a failed write silently dropped the window: the next successful flush saved
// a later cursor, so the events were never replayed (hours lost during PG outages).
// The live buffers hold events NEWER than the snapshot, so merge per buffer semantics:
// counters add, bitmasks OR, and for last-write-wins state the live entry is kept.
type Snapshot = ReturnType<typeof snapshotBuffers>;
function addInto(buf: Map<string, number>, rows: [string, number][]) {
  for (const [k, n] of rows) buf.set(k, (buf.get(k) ?? 0) + n);
}
function restoreSnapshot(s: Snapshot) {
  for (const [k, bits] of s.activityRows) activityBuffer.set(k, (activityBuffer.get(k) ?? 0) | bits);
  addInto(postCountBuffer, s.postCountRows);
  addInto(deleteBuffer, s.deleteRows);
  addInto(postDeleteBuffer, s.postDeleteRows);
  addInto(starterpackBuffer, s.starterpackRows);
  addInto(langBuffer, s.langRows);
  addInto(collectionBuffer, s.collectionRows);
  addInto(feedLikeBuffer, s.feedLikeRows);
  for (const [date, v] of s.langStatsRows) {
    const cur = langStatsBuffer.get(date) ?? { total: 0, tagged: 0 };
    langStatsBuffer.set(date, { total: cur.total + v.total, tagged: cur.tagged + v.tagged });
  }
  // Append-only versions: older ones go back in front to keep observation order. Pushed in
  // a loop, not spread: after a long outage the arrays can exceed the call-argument limit.
  const newerProfiles = profileBuffer.splice(0, profileBuffer.length);
  for (const r of s.profileRows) profileBuffer.push(r);
  for (const r of newerProfiles) profileBuffer.push(r);
  const newerEdges = edgeRowBuffer.splice(0, edgeRowBuffer.length);
  for (const r of s.edgeRows) edgeRowBuffer.push(r);
  for (const r of newerEdges) edgeRowBuffer.push(r);
  const newerPostDeletes = postDeleteEventBuffer.splice(0, postDeleteEventBuffer.length);
  for (const r of s.postDeleteEvents) postDeleteEventBuffer.push(r);
  for (const r of newerPostDeletes) postDeleteEventBuffer.push(r);
  const newerPostEdits = postEditEventBuffer.splice(0, postEditEventBuffer.length);
  for (const r of s.postEditEvents) postEditEventBuffer.push(r);
  for (const r of newerPostEdits) postEditEventBuffer.push(r);
  for (const [uri, meta] of s.feedGenRows) if (!feedGenBuffer.has(uri)) feedGenBuffer.set(uri, meta);
  for (const uri of s.feedGenDeletes) feedGenDeleteBuffer.add(uri);
  // A later like or unlike of the same edge supersedes the snapshot's.
  for (const [k, v] of s.feedLikeEdges) {
    if (!feedLikeEdgeBuffer.has(k) && !feedUnlikeBuffer.has(k)) feedLikeEdgeBuffer.set(k, v);
  }
  for (const k of s.feedUnlikes) if (!feedLikeEdgeBuffer.has(k)) feedUnlikeBuffer.add(k);
}

// Errors that will fail identically on every retry (bad value, constraint violation).
// Restoring those would wedge the collector on one poison row, so they're dropped instead.
function isDataError(err: unknown): boolean {
  const code = (err as { code?: unknown })?.code;
  return typeof code === "string" && /^2[23]/.test(code);
}

function logFlush(snapshot: ReturnType<typeof snapshotBuffers>) {
  const { activityRows, deleteRows, postDeleteRows, starterpackRows, langRows, langStatsRows, collectionRows, profileRows, feedGenRows, feedLikeRows, feedUnlikes } = snapshot;
  const postsThisFlush  = langStatsRows.reduce((s, [, v]) => s + v.total, 0);
  const taggedThisFlush = langStatsRows.reduce((s, [, v]) => s + v.tagged, 0);
  totalActivityFlushed    += activityRows.length;
  totalDeletesFlushed     += deleteRows.reduce((s, [, c]) => s + c, 0);
  totalPostDeletesFlushed += postDeleteRows.reduce((s, [, c]) => s + c, 0);
  totalStarterpackFlushed += starterpackRows.reduce((s, [, c]) => s + c, 0);
  totalLangDIDsFlushed    += langRows.length;
  totalCollectionsFlushed += collectionRows.length;
  totalFeedGensFlushed    += feedGenRows.length;
  totalFeedLikesFlushed   += feedLikeRows.reduce((s, [, c]) => s + c, 0);
  totalProfilesFlushed    += profileRows.length;
  const tagPct = postsThisFlush > 0 ? ((taggedThisFlush / postsThisFlush) * 100).toFixed(1) : "—";
  const collectionNote = collectionTrackingPaused ? " [collection tracking PAUSED]" : ` collections=${collectionRows.length.toLocaleString()}`;
  console.log(
    `[activity] Flushed activity=${activityRows.length.toLocaleString()} deletes=${deleteRows.length} types postdel=${postDeleteRows.length.toLocaleString()} dids starterpack=${starterpackRows.length} uris lang=${langRows.length.toLocaleString()} did×lang (${tagPct}% tagged)${collectionNote} feeds=${feedGenRows.length} feed_likes=${feedLikeRows.reduce((s, [, c]) => s + c, 0)} unlikes=${feedUnlikes.length} profiles=${profileRows.length.toLocaleString()} edges=${snapshot.edgeRows.length.toLocaleString()} (Σ${totalEdgesFlushed.toLocaleString()}) | ` +
    `totals: activity=${totalActivityFlushed.toLocaleString()} deletes=${totalDeletesFlushed.toLocaleString()} postdel=${totalPostDeletesFlushed.toLocaleString()} starterpack=${totalStarterpackFlushed.toLocaleString()} lang_dids=${totalLangDIDsFlushed.toLocaleString()} collections=${totalCollectionsFlushed.toLocaleString()} feed_gens=${totalFeedGensFlushed.toLocaleString()} feed_likes=${totalFeedLikesFlushed.toLocaleString()} profiles=${totalProfilesFlushed.toLocaleString()} | ` +
    `events=${totalEvents.toLocaleString()} | cursor=${snapshot.cursorToSave}`
  );
}

// Async flush: snapshots buffers immediately (so new events accumulate while we write),
// then upserts to Postgres in chunks, yielding between chunks to keep the event loop
// responsive during backfill when events arrive faster than writes can drain.
const ACTIVITY_CHUNK_SIZE = 5_000;
// profile_records has 13 columns; 65,534 / 13 = 5,041 rows max per statement.
const PROFILE_CHUNK_SIZE = 4_000;

async function flush() {
  // Every buffer snapshotted below must appear here, or its rows sit unflushed until some
  // OTHER buffer happens to be non-empty. postDeleteBuffer and langStatsBuffer were missing:
  // masked today because a post delete also writes deleteBuffer and lang stats accompany
  // posts in activityBuffer, but that is a coincidence of the current call sites, not a rule.
  const nothingBuffered =
    activityBuffer.size === 0 && postCountBuffer.size === 0 && deleteBuffer.size === 0 && postDeleteBuffer.size === 0 &&
    starterpackBuffer.size === 0 && langBuffer.size === 0 && langStatsBuffer.size === 0 &&
    collectionBuffer.size === 0 && feedGenBuffer.size === 0 && feedGenDeleteBuffer.size === 0 &&
    feedLikeBuffer.size === 0 && profileBuffer.length === 0 &&
    edgeRowBuffer.length === 0 && postDeleteEventBuffer.length === 0 && postEditEventBuffer.length === 0;
  if (nothingBuffered) return;

  // Async collection row-count check before snapshotting buffers.
  if (!collectionTrackingPaused && collectionBuffer.size > 0) {
    const [{ n }] = await sql<{ n: number }[]>`SELECT COUNT(*)::int AS n FROM activity.collection_activity`;
    if (n >= MAX_COLLECTION_ROWS) {
      console.warn(`[activity] collection_activity has ${n.toLocaleString()} rows (limit ${MAX_COLLECTION_ROWS.toLocaleString()}). Pausing collection tracking.`);
      collectionTrackingPaused = true;
      collectionBuffer.clear();
    }
  }

  const snapshot = snapshotBuffers();
  try {
    // One transaction per flush: a failure mid-way rolls back every chunk, so restoring the
    // snapshot and retrying can't double-count the additive tables.
    await sql.begin(tx => writeSnapshot(tx, snapshot));
  } catch (err) {
    if (isDataError(err)) {
      console.error(`[activity] flush rejected by PG (${(err as { code?: string }).code}); dropping this window's snapshot`);
    } else {
      restoreSnapshot(snapshot);
    }
    throw err;
  }

  // Edge capture is best-effort and runs AFTER the cursor is saved: a miniext outage must never
  // block the activity pipeline or stall the cursor. Lost edges are re-derivable by the quarterly
  // snapshot scan. The sink bin-packs internally; we just hand it the flush's edge rows.
  if (edgeSink && snapshot.edgeRows.length) {
    try {
      await edgeSink.write(snapshot.edgeRows);
      totalEdgesFlushed += snapshot.edgeRows.length;
      const today = new Date().toISOString().slice(0, 10);
      if (today !== edgeDay) {                     // UTC day rolled over → compact the parts
        edgeDay = today;
        await edgeSink.compact();
      }
    } catch (e) {
      console.error("[edges] write failed (continuing, scan will backfill):", (e as Error).message);
    }
  }


  logFlush(snapshot);
}

async function writeSnapshot(tx: Tx, snapshot: Snapshot) {
  const { activityRows, postCountRows, deleteRows, postDeleteRows, postDeleteEvents, postEditEvents, starterpackRows, langRows, langStatsRows, collectionRows, profileRows, feedGenRows, feedGenDeletes, feedLikeRows, feedLikeEdges, feedUnlikes, cursorToSave } = snapshot;

  // did_activity_daily — chunked upsert: bitmask OR-merged, post_count added.
  const postCounts = new Map(postCountRows);
  for (let i = 0; i < activityRows.length; i += ACTIVITY_CHUNK_SIZE) {
    const chunk = activityRows.slice(i, i + ACTIVITY_CHUNK_SIZE).map(([entry, bits]) => {
      const pipe = entry.indexOf("|");
      return { did: entry.slice(0, pipe), date: entry.slice(pipe + 1), activity_types: bits, post_count: postCounts.get(entry) ?? 0 };
    });
    await tx`
      INSERT INTO activity.did_activity_daily ${tx(chunk, "did", "date", "activity_types", "post_count")}
      ON CONFLICT (did, date) DO UPDATE SET
        activity_types = did_activity_daily.activity_types | EXCLUDED.activity_types,
        post_count = COALESCE(did_activity_daily.post_count, 0) + EXCLUDED.post_count
    `;
    if (i + ACTIVITY_CHUNK_SIZE < activityRows.length) {
      await new Promise<void>(resolve => setImmediate(resolve));
    }
  }

  // did_langs — chunked upsert accumulating post counts.
  const now = new Date();
  for (let i = 0; i < langRows.length; i += ACTIVITY_CHUNK_SIZE) {
    const chunk = langRows.slice(i, i + ACTIVITY_CHUNK_SIZE).map(([key, count]) => {
      const pipe = key.indexOf("|");
      return { did: key.slice(0, pipe), lang: key.slice(pipe + 1), post_count: count, last_seen: now };
    });
    await tx`
      INSERT INTO activity.did_langs ${tx(chunk, "did", "lang", "post_count", "last_seen")}
      ON CONFLICT (did, lang) DO UPDATE SET
        post_count = did_langs.post_count + EXCLUDED.post_count,
        last_seen  = EXCLUDED.last_seen
    `;
    if (i + ACTIVITY_CHUNK_SIZE < langRows.length) {
      await new Promise<void>(resolve => setImmediate(resolve));
    }
  }

  // post_deletes_daily — one row per (did, date); can be many distinct DIDs per
  // flush, so chunk + yield like did_activity_daily (3 cols, ~21K-row param cap).
  for (let i = 0; i < postDeleteRows.length; i += ACTIVITY_CHUNK_SIZE) {
    const chunk = postDeleteRows.slice(i, i + ACTIVITY_CHUNK_SIZE).map(([entry, count]) => {
      const pipe = entry.indexOf("|");
      return { did: entry.slice(0, pipe), date: entry.slice(pipe + 1), count };
    });
    await tx`
      INSERT INTO activity.post_deletes_daily ${tx(chunk, "did", "date", "count")}
      ON CONFLICT (did, date) DO UPDATE SET count = post_deletes_daily.count + EXCLUDED.count
    `;
    if (i + ACTIVITY_CHUNK_SIZE < postDeleteRows.length) {
      await new Promise<void>(resolve => setImmediate(resolve));
    }
  }

  // post_delete_events — append-only, 4 cols.
  for (let i = 0; i < postDeleteEvents.length; i += ACTIVITY_CHUNK_SIZE) {
    const chunk = postDeleteEvents.slice(i, i + ACTIVITY_CHUNK_SIZE);
    await tx`
      INSERT INTO activity.post_delete_events ${tx(chunk, "did", "rkey", "post_created_at", "deleted_at")}
    `;
    if (i + ACTIVITY_CHUNK_SIZE < postDeleteEvents.length) {
      await new Promise<void>(resolve => setImmediate(resolve));
    }
  }

  // post_edit_events — append-only, 5 cols.
  for (let i = 0; i < postEditEvents.length; i += ACTIVITY_CHUNK_SIZE) {
    const chunk = postEditEvents.slice(i, i + ACTIVITY_CHUNK_SIZE);
    await tx`
      INSERT INTO activity.post_edit_events ${tx(chunk, "did", "rkey", "cid", "post_created_at", "edited_at")}
    `;
    if (i + ACTIVITY_CHUNK_SIZE < postEditEvents.length) {
      await new Promise<void>(resolve => setImmediate(resolve));
    }
  }

  // profile_records — APPEND-ONLY, no ON CONFLICT: every observed version is a new row,
  // because avatar/name rotation is the entity-resolution signal. 13 columns, so the
  // chunk is smaller than ACTIVITY_CHUNK_SIZE to stay under the 65,534-parameter limit.
  for (let i = 0; i < profileRows.length; i += PROFILE_CHUNK_SIZE) {
    const chunk = profileRows.slice(i, i + PROFILE_CHUNK_SIZE);
    await tx`
      INSERT INTO activity.profile_records ${tx(chunk,
        "did", "observed_at", "operation", "source", "display_name", "description",
        "avatar_cid", "banner_cid", "joined_via_starterpack_uri", "pinned_post_uri",
        "self_labels", "record_created_at", "content_hash")}
    `;
    if (i + PROFILE_CHUNK_SIZE < profileRows.length) {
      await new Promise<void>(resolve => setImmediate(resolve));
    }
  }

  // collection_activity is unbounded per flush (one row per collection×did×date) and
  // starterpack_joins can grow large too — batch both to stay under Postgres's
  // 65,534-parameter limit (4 / 3 cols per row respectively).
  for (let i = 0; i < collectionRows.length; i += ACTIVITY_CHUNK_SIZE) {
    const chunk = collectionRows.slice(i, i + ACTIVITY_CHUNK_SIZE).map(([key, count]) => {
      const [collection, did, date] = key.split("|");
      return { collection, did, date, event_count: count };
    });
    await tx`
      INSERT INTO activity.collection_activity ${tx(chunk, "collection", "did", "date", "event_count")}
      ON CONFLICT (collection, did, date) DO UPDATE SET
        event_count = collection_activity.event_count + EXCLUDED.event_count
    `;
  }
  for (let i = 0; i < starterpackRows.length; i += ACTIVITY_CHUNK_SIZE) {
    const chunk = starterpackRows.slice(i, i + ACTIVITY_CHUNK_SIZE).map(([key, count]) => {
      const pipe = key.indexOf("|");
      return { starterpack_uri: key.slice(0, pipe), date: key.slice(pipe + 1), count };
    });
    await tx`
      INSERT INTO activity.starterpack_joins_daily ${tx(chunk, "starterpack_uri", "date", "count")}
      ON CONFLICT (starterpack_uri, date) DO UPDATE SET count = starterpack_joins_daily.count + EXCLUDED.count
    `;
  }

  // Small tables (bounded by event-type / distinct-feed / date cardinality) — fire in parallel.
  await Promise.all([
    deleteRows.length > 0 && tx`
      INSERT INTO activity.delete_events_daily ${tx(deleteRows.map(([key, count]) => {
        const pipe = key.indexOf("|");
        return { date: key.slice(0, pipe), event_type: key.slice(pipe + 1), count };
      }), "date", "event_type", "count")}
      ON CONFLICT (date, event_type) DO UPDATE SET count = delete_events_daily.count + EXCLUDED.count
    `,
    feedGenRows.length > 0 && tx`
      INSERT INTO activity.feed_generators ${tx([...feedGenRows].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)).map(([uri, meta]) => ({   // uri order: same lock order as the backfills
        uri, creator_did: meta.creatorDid, display_name: meta.displayName,
        description: meta.description, service_did: meta.serviceDid, first_seen: meta.firstSeen,
        skyfeed_builder: tx.json(meta.skyfeedBuilder as never),
      })), "uri", "creator_did", "display_name", "description", "service_did", "first_seen", "skyfeed_builder")}
      ON CONFLICT (uri) DO UPDATE SET
        display_name    = COALESCE(EXCLUDED.display_name, feed_generators.display_name),
        description     = COALESCE(EXCLUDED.description,  feed_generators.description),
        service_did     = COALESCE(EXCLUDED.service_did,  feed_generators.service_did),
        skyfeed_builder = EXCLUDED.skyfeed_builder,   -- every event carries the whole record
        deleted_at      = NULL
    `,
    feedGenDeletes.length > 0 && tx`
      UPDATE activity.feed_generators SET deleted_at = NOW()
      WHERE uri = ANY(${feedGenDeletes})
    `,
    feedLikeRows.length > 0 && tx`
      INSERT INTO activity.feed_generator_likes_daily ${tx(feedLikeRows.map(([key, count]) => {
        const pipe = key.lastIndexOf("|");
        return { feed_uri: key.slice(0, pipe), date: key.slice(pipe + 1), likes: count };
      }), "feed_uri", "date", "likes")}
      ON CONFLICT (feed_uri, date) DO UPDATE SET likes = feed_generator_likes_daily.likes + EXCLUDED.likes
    `,
    feedLikeEdges.length > 0 && tx`
      INSERT INTO feeds.feed_likes ${tx(feedLikeEdges.map(([key, { createdAt, rkey }]) => {
        const pipe = key.lastIndexOf("|");
        return {
          feed_uri:   key.slice(0, pipe),
          liker_did:  key.slice(pipe + 1),
          created_at: createdAt,
          source:     "jetstream",
          like_rkey:  rkey,
        };
      }), "feed_uri", "liker_did", "created_at", "source", "like_rkey")}
      ON CONFLICT (feed_uri, liker_did) DO UPDATE SET like_rkey = EXCLUDED.like_rkey
    `,
    feedUnlikes.length > 0 && tx`
      DELETE FROM feeds.feed_likes f
      USING unnest(${feedUnlikes.map(k => k.slice(0, k.lastIndexOf("|")))}::text[],
                   ${feedUnlikes.map(k => k.slice(k.lastIndexOf("|") + 1))}::text[]) AS u(feed_uri, liker_did)
      WHERE f.feed_uri = u.feed_uri AND f.liker_did = u.liker_did
    `,
    langStatsRows.filter(([, v]) => v.total > 0).length > 0 && tx`
      INSERT INTO activity.lang_stats ${tx(langStatsRows.filter(([, v]) => v.total > 0).map(([date, { total, tagged }]) => ({
        date, total_posts: total, tagged_posts: tagged, updated_at: now,
      })), "date", "total_posts", "tagged_posts", "updated_at")}
      ON CONFLICT (date) DO UPDATE SET
        total_posts  = lang_stats.total_posts  + EXCLUDED.total_posts,
        tagged_posts = lang_stats.tagged_posts + EXCLUDED.tagged_posts,
        updated_at   = EXCLUDED.updated_at
    `,
  ].filter(Boolean));

  // Cursor commits in the same transaction as the data, so it never gets ahead of what was written.
  if (cursorToSave > 0) {
    await tx`
      INSERT INTO activity.jetstream_cursor (id, cursor, updated_at)
      VALUES (1, ${BigInt(cursorToSave)}, NOW())
      ON CONFLICT (id) DO UPDATE SET cursor = EXCLUDED.cursor, updated_at = EXCLUDED.updated_at
    `;
  }
}

// Serialize all flushes. flush() is fired from four places (timer, pressure-flush,
// reconnect-close, shutdown); nothing stopped two from running at once, and two
// concurrent flush() calls grab different pooled connections and run INSERT ... ON
// CONFLICT on did_activity_daily in different key orders → 40P01 self-deadlock
// (and lost flushes => undercounts on the additive tables). flushNow() runs flushes
// one at a time on a promise chain. Callers that arrive while a flush is already
// queued (not yet started) coalesce onto that queued run, and the returned promise
// resolves only when their covering flush completes — so the pressure path can still
// await an actual drain before it resumes the socket.
let flushChain: Promise<void> = Promise.resolve();
let flushQueued = false;
function flushNow(): Promise<void> {
  if (flushQueued) return flushChain;       // a not-yet-started flush will cover us
  flushQueued = true;
  flushChain = flushChain
    .catch(() => {})                        // a prior failure must not break the chain
    .then(() => { flushQueued = false; return flush(); });
  return flushChain;
}

async function pruneOldRows() {
  // No retention configured (or a non-numeric value): keep everything. Without
  // this guard a zero/NaN cutoff would resolve to today and wipe the tables.
  if (!Number.isFinite(RETENTION_DAYS) || RETENTION_DAYS <= 0) return;
  const cutoff = new Date(Date.now() - RETENTION_DAYS * 24 * 60 * 60 * 1000)
    .toISOString().slice(0, 10);
  const [a, d] = await Promise.all([
    sql`DELETE FROM activity.did_activity_daily WHERE date < ${cutoff}`,
    sql`DELETE FROM activity.delete_events_daily WHERE date < ${cutoff}`,
    sql`DELETE FROM activity.post_deletes_daily WHERE date < ${cutoff}`,
    sql`DELETE FROM activity.post_delete_events WHERE deleted_at < ${cutoff}`,
    sql`DELETE FROM activity.post_edit_events WHERE edited_at < ${cutoff}`,
    sql`DELETE FROM activity.lang_stats WHERE date < ${cutoff}`,
    sql`DELETE FROM activity.collection_activity WHERE date < ${cutoff}`,
  ]);
  if (a.count > 0 || d.count > 0) {
    console.log(`[activity] Pruned ${a.count.toLocaleString()} activity + ${d.count.toLocaleString()} delete rows older than ${cutoff}`);
  }
}

// A post record's text to the scorer; created_at is the event time, so for an edit it's the edit time.
// eslint-disable-next-line @typescript-eslint/no-explicit-any
function bufferPostForScoring(evt: any, edited: boolean) {
  const record = evt.commit.record;
  const text = typeof record?.text === "string" ? record.text.trim() : "";
  if (text.length === 0) return;
  const embedType = record?.embed?.$type;
  bufferPost({
    uri:           `at://${evt.did}/app.bsky.feed.post/${evt.commit.rkey}`,
    did:           evt.did,
    rkey:          evt.commit.rkey,
    text,
    langs:         Array.isArray(record?.langs) ? record.langs : [],
    reply_to:      typeof record?.reply?.parent?.uri === "string" ? record.reply.parent.uri : null,
    quote_of:      (embedType === "app.bsky.embed.record" || embedType === "app.bsky.embed.recordWithMedia")
                     ? (record?.embed?.record?.uri ?? null)
                     : null,
    created_at_us: evt.time_us,
    edited,
  });
}

function recordDelete(key: string) {
  deleteBuffer.set(key, (deleteBuffer.get(key) ?? 0) + 1);
}

// Stall detection: if no message is received within this window the connection
// is considered hung (TCP half-open). We close it ourselves to trigger reconnect.
const STALL_TIMEOUT_MS = 120_000;
// Client-side ping keeps the server from closing idle connections.
const PING_INTERVAL_MS = 30_000;

// lastCursor is loaded from PG at startup in main(); on reconnect we pass whatever
// we last observed so the relay resumes from the right position.
function connect() {
  const cursor = lastCursor || undefined;

  const relay = JETSTREAM_RELAYS[relayIdx % JETSTREAM_RELAYS.length];
  const url = `${relay}?${COLLECTION_PARAMS}${cursor ? `&cursor=${cursor}` : ""}`;
  console.log(`[activity] Connecting to ${relay.replace("wss://", "")}${cursor ? ` from cursor ${cursor}` : " live"}...`);

  const ws = new WebSocket(url);

  let stallTimer: ReturnType<typeof setTimeout> | null = null;
  let pingTimer: ReturnType<typeof setInterval> | null = null;

  function resetStallTimer() {
    if (stallTimer) clearTimeout(stallTimer);
    stallTimer = setTimeout(() => {
      console.warn(`[activity] No messages in ${STALL_TIMEOUT_MS / 1000}s — connection stalled. Reconnecting...`);
      ws.terminate();
    }, STALL_TIMEOUT_MS);
  }

  function cleanup() {
    if (stallTimer) { clearTimeout(stallTimer); stallTimer = null; }
    if (pingTimer)  { clearInterval(pingTimer);  pingTimer  = null; }
  }

  ws.on("open", () => {
    const collectionStatus = NO_COLLECTION_TRACKING
      ? "DISABLED (--no-collection-tracking)"
      : `enabled, pauses at ${MAX_COLLECTION_ROWS.toLocaleString()} rows`;
    console.log(`[activity] Connected. Retention: ${RETENTION_DAYS > 0 ? `${RETENTION_DAYS}d` : "off (keep all history)"}. Flushing every ${FLUSH_INTERVAL_MS / 1000}s. Collection tracking: ${collectionStatus}`);
    resetStallTimer();
    pingTimer = setInterval(() => {
      if (ws.readyState === WebSocket.OPEN) ws.ping();
    }, PING_INTERVAL_MS);
  });

  ws.on("message", (data: Buffer) => {
    resetStallTimer();
    try {
      const evt = JSON.parse(data.toString());
      const date = new Date(evt.time_us / 1000).toISOString().slice(0, 10);
      lastCursor = evt.time_us;
      totalEvents++;

      // did:web PDS discovery: capture every did:web DID seen in the stream
      if (typeof evt.did === "string" && evt.did.startsWith("did:web:") && !didWebResolved.has(evt.did)) {
        didWebSeen.add(evt.did);
      }

      if (evt.kind === "commit") {
        // Edge capture (both create and delete ops) — one pure call covers all edge relations.
        if (edgeSink) {
          const er = edgesFromEvent(evt as unknown as CommitEvent, { captureLikes: CAPTURE_LIKES });
          for (const r of er) edgeRowBuffer.push(r);
        }

        if (evt.commit.operation === "create") {
          // Activity: track which collection types were seen per (did, date)
          const collection = evt.commit.collection;
          const key = `${evt.did}|${date}`;
          const bit = ACTIVITY_BITS[collection] ?? 0;
          if (bit) activityBuffer.set(key, (activityBuffer.get(key) ?? 0) | bit);

          // Collection activity: track anything not already covered by the bitmask
          if (!collectionTrackingPaused && !(collection in ACTIVITY_BITS)) {
            const ckey = `${collection}|${evt.did}|${date}`;
            collectionBuffer.set(ckey, (collectionBuffer.get(ckey) ?? 0) + 1);
          }

          // Reply / quote sub-type bits + post scoring buffer
          if (collection === "app.bsky.feed.post") {
            postCountBuffer.set(key, (postCountBuffer.get(key) ?? 0) + 1);
            const record = evt.commit.record;
            if (record?.reply) {
              activityBuffer.set(key, (activityBuffer.get(key) ?? 0) | BIT_REPLIED);
            }
            const embedType = record?.embed?.$type;
            if (embedType === "app.bsky.embed.record" || embedType === "app.bsky.embed.recordWithMedia") {
              activityBuffer.set(key, (activityBuffer.get(key) ?? 0) | BIT_QUOTED);
            }
            bufferPostForScoring(evt, false);
          }

          // Lang tracking: extract langs[] from post records
          if (collection === "app.bsky.feed.post") {
            const ls = langStatsBuffer.get(date) ?? { total: 0, tagged: 0 };
            ls.total++;
            const langs = evt.commit.record?.langs;
            if (Array.isArray(langs) && langs.length > 0) {
              ls.tagged++;
              for (const lang of langs as string[]) {
                if (typeof lang !== "string" || lang.length > 20) continue;
                const key = `${evt.did}|${lang}`;
                langBuffer.set(key, (langBuffer.get(key) ?? 0) + 1);
              }
            }
            langStatsBuffer.set(date, ls);
          }

          // Starter pack joins: profile creates that reference a joinedViaStarterPack
          if (collection === "app.bsky.actor.profile") {
            const uri = evt.commit.record?.joinedViaStarterPack?.uri;
            if (typeof uri === "string" && uri.startsWith("at://")) {
              const spKey = `${uri}|${date}`;
              starterpackBuffer.set(spKey, (starterpackBuffer.get(spKey) ?? 0) + 1);
            }
            recordProfile(evt.did, evt.commit.record, "create");
          }

          // Feed generator creates
          if (collection === "app.bsky.feed.generator") recordFeedGen(evt.did, evt.commit.rkey, evt.commit.record, date);

          // Feed likes: only count likes whose subject is a feed generator
          if (collection === "app.bsky.feed.like") {
            const subjectUri = evt.commit.record?.subject?.uri;
            if (typeof subjectUri === "string" && subjectUri.includes("/app.bsky.feed.generator/")) {
              const lkey = `${subjectUri}|${date}`;
              feedLikeBuffer.set(lkey, (feedLikeBuffer.get(lkey) ?? 0) + 1);
              // Keep the liker DID too — this is the user×feed matrix the recommender trains on
              const createdAt = evt.commit.record?.createdAt;
              const edgeKey = `${subjectUri}|${evt.did}`;
              feedLikeEdgeBuffer.set(edgeKey, {
                createdAt: typeof createdAt === "string" ? createdAt : new Date().toISOString(),
                rkey:      evt.commit.rkey,
              });
              feedUnlikeBuffer.delete(edgeKey);   // a re-like supersedes an unlike in this window
              feedLikeKeys.set(`${evt.did}|${evt.commit.rkey}`, subjectUri);
            }
          }
        } else if (evt.commit.operation === "update") {
          // an edited post: the event here, the new text to the scorer
          if (evt.commit.collection === "app.bsky.feed.post") {
            if (CAPTURE_POST_EDIT_EVENTS && typeof evt.commit.cid === "string") {
              postEditEventBuffer.push({
                did: evt.did, rkey: evt.commit.rkey, cid: evt.commit.cid,
                post_created_at: tidToDate(evt.commit.rkey), edited_at: new Date(evt.time_us / 1000),
              });
            }
            bufferPostForScoring(evt, true);
          }
          if (evt.commit.collection === "app.bsky.actor.profile") {
            recordProfile(evt.did, evt.commit.record, "update");
          }
          // an edited feed (new name, description or SkyFeed recipe)
          if (evt.commit.collection === "app.bsky.feed.generator") {
            recordFeedGen(evt.did, evt.commit.rkey, evt.commit.record, date);
          }
        } else if (evt.commit.operation === "delete") {
          // Record-level delete by collection
          recordDelete(`${date}|record:${evt.commit.collection}`);

          // Per-DID attribution for post deletes (who deletes posts, how many)
          if (evt.commit.collection === "app.bsky.feed.post") {
            const pkey = `${evt.did}|${date}`;
            postDeleteBuffer.set(pkey, (postDeleteBuffer.get(pkey) ?? 0) + 1);
            if (CAPTURE_POST_DELETE_EVENTS) {
              postDeleteEventBuffer.push({
                did: evt.did, rkey: evt.commit.rkey,
                post_created_at: tidToDate(evt.commit.rkey), deleted_at: new Date(evt.time_us / 1000),
              });
            }
          }

          // Unlikes: remove the edge if this like record was one of our feed likes
          if (evt.commit.collection === "app.bsky.feed.like") {
            const likeKey = `${evt.did}|${evt.commit.rkey}`;
            const feedUri = feedLikeKeys.get(likeKey);
            if (feedUri) {
              feedLikeKeys.delete(likeKey);
              const edgeKey = `${feedUri}|${evt.did}`;
              // liked and unliked within one flush window: drop the pending insert instead
              if (!feedLikeEdgeBuffer.delete(edgeKey)) feedUnlikeBuffer.add(edgeKey);
            }
          }

          // Feed generator deletes: mark the URI so we can tombstone the row
          if (evt.commit.collection === "app.bsky.feed.generator") {
            feedGenDeleteBuffer.add(`at://${evt.did}/app.bsky.feed.generator/${evt.commit.rkey}`);
          }
        }
      } else if (evt.kind === "account") {
        const status = evt.account?.active === false
          ? (evt.account.status ?? "deleted")
          : "reactivated";
        recordDelete(`${date}|account:${status}`);
      } else if (evt.kind === "identity") {
        recordDelete(`${date}|identity`);
      } else if (evt.kind === "tombstone") {
        recordDelete(`${date}|tombstone`);
      }
      // Pressure-based flush: during backfill events arrive faster than async writes
      // can drain. Pause the socket so TCP backpressure propagates to the relay and
      // we stop accumulating until the flush completes.
      if (!pressureFlushPending &&
          activityBuffer.size + langBuffer.size + collectionBuffer.size > BUFFER_FLUSH_THRESHOLD) {
        pressureFlushPending = true;
        ws.pause();
        if (stallTimer) { clearTimeout(stallTimer); stallTimer = null; }
        flushNow()
          .catch(err => console.error("[activity] pressure flush error:", err))
          .finally(() => {
            pressureFlushPending = false;
            ws.resume();
            resetStallTimer();
          });
      }
    } catch {
      // skip malformed
    }
  });

  ws.on("pong", () => {
    // Server acknowledged our ping — connection is alive
    resetStallTimer();
  });

  ws.on("error", (err: Error) => {
    console.error(`[activity] WebSocket error: ${err.message}`);
  });

  ws.on("close", (code, reason) => {
    cleanup();
    flushNow().catch(err => console.error("[activity] close flush error:", err));
    relayIdx++;
    const next = JETSTREAM_RELAYS[relayIdx % JETSTREAM_RELAYS.length];
    const why = code !== 1000 ? ` (code ${code}${reason?.length ? `: ${reason}` : ""})` : "";
    console.log(`[activity] Disconnected${why}. Trying ${next.replace("wss://", "")} in ${RECONNECT_DELAY_MS / 1000}s...`);
    setTimeout(connect, RECONNECT_DELAY_MS);
  });
}

async function main() {
  console.log(`\n=== Jetstream Activity Collector ===`);

  // Load cursor from PG (or compute backfill start).
  if (BACKFILL_HOURS !== null) {
    const backfillStartMs   = Date.now() - BACKFILL_HOURS * 60 * 60 * 1000;
    lastCursor              = backfillStartMs * 1000;
    const backfillDate      = new Date(backfillStartMs).toISOString().slice(0, 10);
    const midnightMs        = new Date(backfillDate + "T00:00:00.000Z").getTime();
    const isPartialStartDay = backfillStartMs > midnightMs + 1000;
    const deleteFromDate    = isPartialStartDay
      ? new Date(midnightMs + 86_400_000).toISOString().slice(0, 10)
      : backfillDate;
    console.log(`[activity] Backfill mode: cursor set to ${BACKFILL_HOURS}h ago (${new Date(backfillStartMs).toISOString()})`);
    console.log(`[activity] Clearing additive daily tables from ${deleteFromDate} to prevent double-counting...`
      + (isPartialStartDay ? ` (skipping partial start date ${backfillDate})` : ""));
    // collection_activity uses (collection, did, date) PK — replaying only inflates
    // event_count, not unique DID counts. No delete needed; backfill upserts safely.
    await Promise.all([
      sql`DELETE FROM activity.delete_events_daily WHERE date >= ${deleteFromDate}`,
      sql`DELETE FROM activity.post_deletes_daily WHERE date >= ${deleteFromDate}`,
      sql`DELETE FROM activity.starterpack_joins_daily WHERE date >= ${deleteFromDate}`,
      sql`DELETE FROM activity.feed_generator_likes_daily WHERE date >= ${deleteFromDate}`,
      sql`DELETE FROM activity.lang_stats WHERE date >= ${deleteFromDate}`,
    ]);
  } else {
    const rows = await sql<{ cursor: string }[]>`SELECT cursor FROM activity.jetstream_cursor WHERE id = 1`;
    lastCursor = rows[0] ? Number(rows[0].cursor) : 0;
    if (lastCursor) console.log(`[activity] Resuming from cursor ${lastCursor} (${new Date(lastCursor / 1000).toISOString()})`);
  }

  // Feed likes we can match an unlike against (only rows captured with an rkey)
  const likeKeyRows = await sql<{ feed_uri: string; liker_did: string; like_rkey: string }[]>`
    SELECT feed_uri, liker_did, like_rkey FROM feeds.feed_likes WHERE like_rkey IS NOT NULL
  `;
  for (const r of likeKeyRows) feedLikeKeys.set(`${r.liker_did}|${r.like_rkey}`, r.feed_uri);
  console.log(`[activity] Loaded ${feedLikeKeys.size.toLocaleString()} feed-like keys for unlike matching`);

  // Init edge capture only if the target drive is mounted — otherwise disable it loudly rather than
  // erroring every flush. The activity pipeline runs regardless.
  if (CAPTURE_EDGES) {
    const parent = path.dirname(EDGES_DIR);
    if (existsSync(parent)) {
      edgeSink = new ParquetPartsSink(EDGES_DIR, 200_000, 5 * 60_000);
      console.log(`[edges] capturing -> ${EDGES_DIR} (likes=${CAPTURE_LIKES ? "on" : "off"})`);
    } else {
      console.warn(`[edges] ${parent} not mounted — edge capture DISABLED (mount the drive or set EDGES_DIR)`);
    }
  }

  setInterval(() => {
    flushNow()
      .then(() => pruneOldRows())
      .then(() => resolveAndStoreDidWebs())
      .catch(err => console.error("[activity] flush error:", err));
  }, FLUSH_INTERVAL_MS);

  setInterval(() => {
    flushScorer().catch(err => console.error("[scorer] flush error:", err));
  }, SCORER_FLUSH_INTERVAL_MS);

  for (const sig of ["SIGINT", "SIGTERM"]) {
    process.on(sig, () => {
      console.log(`\n[activity] ${sig} received, flushing...`);
      flushNow()
        .then(() => edgeSink?.compact())          // merge the day's edge parts before exit
        .then(() => scorerShutdown())
        .then(() => sql.end())
        .then(() => process.exit(0))
        .catch(() => process.exit(1));
    });
  }

  connect();
}

main();
