CREATE TABLE IF NOT EXISTS fx_rates (
  currency TEXT PRIMARY KEY,
  usd_ppm  INTEGER NOT NULL  -- USD minor units per 1 local minor unit, times 1,000,000
);

CREATE TABLE IF NOT EXISTS partners (
  code      TEXT PRIMARY KEY,
  share_bps INTEGER NOT NULL  -- partner share of net revenue, basis points
);

CREATE TABLE IF NOT EXISTS transactions (
  id        TEXT PRIMARY KEY,
  posted_on TEXT NOT NULL,
  country   TEXT NOT NULL,
  currency  TEXT NOT NULL,
  gross     INTEGER NOT NULL,   -- minor units, negative for refunds
  tax       INTEGER NOT NULL,   -- minor units, same sign as gross
  tax_code  TEXT NOT NULL,
  kind      TEXT NOT NULL CHECK (kind IN ('sale', 'refund')),
  product   TEXT NOT NULL,
  partner   TEXT REFERENCES partners(code),
  psp_batch TEXT NOT NULL,
  line_id   INTEGER             -- set by aggregate, the drill-down key
);
CREATE INDEX IF NOT EXISTS tx_group ON transactions (posted_on, country, currency, tax_code, product);
CREATE INDEX IF NOT EXISTS tx_batch ON transactions (psp_batch);
CREATE INDEX IF NOT EXISTS tx_line  ON transactions (line_id);

CREATE TABLE IF NOT EXISTS journal_lines (
  id        INTEGER PRIMARY KEY,
  doc       TEXT NOT NULL,      -- one journal document per posting date
  posted_on TEXT NOT NULL,
  country   TEXT NOT NULL,
  currency  TEXT NOT NULL,
  tax_code  TEXT NOT NULL,
  product   TEXT NOT NULL,
  txn_count INTEGER NOT NULL,
  gross     INTEGER NOT NULL,
  tax       INTEGER NOT NULL,
  net       INTEGER NOT NULL,
  gross_usd INTEGER NOT NULL,
  tax_usd   INTEGER NOT NULL,
  net_usd   INTEGER NOT NULL    -- gross_usd - tax_usd, so every document balances
);

CREATE TABLE IF NOT EXISTS bank_deposits (
  id         INTEGER PRIMARY KEY,
  psp_batch  TEXT NOT NULL UNIQUE,
  currency   TEXT NOT NULL,
  amount     INTEGER NOT NULL,  -- what the bank received, minor units
  value_date TEXT NOT NULL
);
CREATE UNIQUE INDEX IF NOT EXISTS jl_group ON journal_lines (posted_on, country, currency, tax_code, product);
