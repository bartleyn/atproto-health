-- One row per app.bsky.feed.post update (edit) seen on Jetstream. Edited text goes to the
-- scorer's GCS stream with edited=true; join on (did, rkey, created_at = edited_at).
-- post_created_at is decoded from the rkey TID (NULL for non-TID rkeys).
-- Append-only, no PK: --backfill-hours replays can duplicate rows; dedupe on (did, rkey, cid) at read.
-- Off switch: CAPTURE_POST_EDIT_EVENTS=0 (~20K rows/day).

CREATE TABLE IF NOT EXISTS activity.post_edit_events (
  did             text        NOT NULL,
  rkey            text        NOT NULL,
  cid             text        NOT NULL,
  post_created_at timestamptz,
  edited_at       timestamptz NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_post_edit_events_edited_at
  ON activity.post_edit_events USING brin (edited_at);
