-- Posts created per (did, date), counted by the Jetstream activity collector.
-- NULL = day not measured (rows before this column shipped); 0 = measured, no posts.

ALTER TABLE activity.did_activity_daily ADD COLUMN IF NOT EXISTS post_count integer;
