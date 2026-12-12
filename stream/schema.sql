-- Raw landing table: every accepted event exactly once, as it arrived (the L of ELT).
CREATE TABLE IF NOT EXISTS raw_events (
  partition INTEGER NOT NULL,
  seq       INTEGER NOT NULL,
  sub       INTEGER NOT NULL,
  period    INTEGER NOT NULL,
  amount    INTEGER NOT NULL,
  PRIMARY KEY (partition, seq)
) WITHOUT ROWID;

-- One billing charge per subscription per month. Built from raw_events in SQL (the T of ELT).
CREATE TABLE IF NOT EXISTS charges (
  sub       INTEGER NOT NULL,
  period    INTEGER NOT NULL,
  amount    INTEGER NOT NULL,
  partition INTEGER NOT NULL,
  seq       INTEGER NOT NULL,
  PRIMARY KEY (sub, period)
) WITHOUT ROWID;

-- What the sender said it published, per partition and UTC day.
CREATE TABLE IF NOT EXISTS manifests (
  win        TEXT NOT NULL,
  partition  INTEGER NOT NULL,
  count      INTEGER NOT NULL,
  last_seq   INTEGER NOT NULL,
  fp_sum     TEXT NOT NULL,   -- uint64 as decimal text
  amount_sum INTEGER NOT NULL,
  status     TEXT NOT NULL,
  PRIMARY KEY (win, partition)
);

CREATE TABLE IF NOT EXISTS stream_exceptions (
  win       TEXT NOT NULL,
  partition INTEGER NOT NULL,
  kind      TEXT NOT NULL,    -- missing or content_mismatch
  from_seq  INTEGER,
  to_seq    INTEGER
);

CREATE TABLE IF NOT EXISTS window_close (
  win      TEXT PRIMARY KEY,
  deadline TEXT NOT NULL,
  status   TEXT NOT NULL,
  charges  INTEGER NOT NULL,
  revenue  INTEGER NOT NULL
);
