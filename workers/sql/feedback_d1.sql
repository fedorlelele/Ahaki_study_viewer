-- Run in the private ASV_FEEDBACK D1 database. This is independent of the Supabase question bank.
CREATE TABLE IF NOT EXISTS tickets (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  request_id TEXT UNIQUE,
  legacy_key TEXT UNIQUE,
  legacy_status TEXT,
  source TEXT NOT NULL CHECK (source IN ('web','simple','tag_lab','print','mac','windows','legacy')),
  reporter_role TEXT NOT NULL CHECK (reporter_role IN ('guest','unapproved','student','teacher','admin','unknown')),
  category TEXT NOT NULL CHECK (category IN ('request','bug','question','answer','explanation','deep_dive','tag','subtopic','materials','other')),
  serial TEXT CHECK (serial GLOB '[AB][0-9][0-9]-[0-9][0-9][0-9]'),
  tag TEXT CHECK (length(tag) BETWEEN 1 AND 100),
  message TEXT NOT NULL CHECK (length(trim(message)) BETWEEN 1 AND 2000),
  status TEXT NOT NULL DEFAULT 'new' CHECK (status IN ('new','reviewing','resolved','closed')),
  revision INTEGER NOT NULL DEFAULT 1,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  CHECK ((request_id IS NULL) = (source = 'legacy') AND (legacy_key IS NOT NULL) = (source = 'legacy')),
  CHECK (source = 'legacy' OR serial IS NOT NULL OR
         (category NOT IN ('question','answer','explanation','deep_dive','subtopic') AND
          (category <> 'tag' OR tag IS NOT NULL)))
);
CREATE INDEX IF NOT EXISTS tickets_status_idx ON tickets(status,id DESC);
CREATE INDEX IF NOT EXISTS tickets_serial_idx ON tickets(serial,id DESC);
-- No ticket ID, IP address or account ID is stored in the throttle table.
CREATE TABLE IF NOT EXISTS submissions (nonce TEXT PRIMARY KEY, actor TEXT NOT NULL, minute INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS submissions_actor_idx ON submissions(actor,minute);
CREATE INDEX IF NOT EXISTS submissions_time_idx ON submissions(minute);
-- Store a verifier only. Provision the Dots read token separately.
CREATE TABLE IF NOT EXISTS inbox_settings (id INTEGER PRIMARY KEY CHECK (id=1), salt TEXT NOT NULL, digest_sha256 TEXT);
INSERT OR IGNORE INTO inbox_settings(id,salt) VALUES (1,lower(hex(randomblob(32))));
