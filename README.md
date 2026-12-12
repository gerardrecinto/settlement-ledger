# settlement-ledger

[![ci](https://github.com/gerardrecinto/settlement-ledger/actions/workflows/ci.yml/badge.svg)](https://github.com/gerardrecinto/settlement-ledger/actions/workflows/ci.yml) [**Live demo and walkthrough**](https://gerardrecinto.github.io/settlement-ledger/) [**Close board**](https://gerardrecinto.github.io/settlement-ledger/board/)

Turns payment transactions into balanced journal entries, explains every bank deposit down to the transactions inside it, traces any single payment end to end, and writes a SAP-shaped journal file. Go and SQLite, with a Pulumi program for the Azure side. It also ingests partitioned events and proves every one arrived (see Events below).

The live demo is the recorded output of the run below, including a deposit that comes in 12.50 short and gets caught.

Everything runs on synthetic data. It does not connect to SAP or to Azure. The export uses SAP FI field names (BUKRS, BELNR, SHKZG, HKONT, WRBTR, MWSKZ) so the file has the right shape, but I have not loaded it into a SAP system.

## Run it

Needs Go 1.26 or newer. No other setup.

```
git clone https://github.com/gerardrecinto/settlement-ledger
cd settlement-ledger
go run . demo -n 100000
```

On my laptop the demo takes about 4 seconds for 100,000 transactions (load 0.6s, aggregate 0.5s). That is one machine, one run, and says nothing about 50 million a day.

## What it does

- **Aggregate.** Transactions in 5 currencies, 6 countries, with VAT and sales tax codes and 3% refunds, group by day, country, currency, tax code and product into journal lines. Money is integer minor units. USD gross and tax are rounded once per line and net is their difference, so every document balances to the cent.
- **Drill down.** `trace -deposit PSP-2026-11-03-USD` lists the journal lines and transaction counts that make up one bank deposit and says whether they add up to the amount received.
- **Reconcile.** `settle -short 1250` withholds 12.50 from one deposit. `reconcile` finds the batch, the expected amount, the received amount and the shortfall.
- **Audit trace.** `trace -txn T00000008` shows the payment, its journal line and the deposit it landed in.
- **SAP-shaped export.** `export-sap` writes debit to clearing, credit to revenue and credit to tax payable per document, per country, and refuses to write a file where any document is out of balance.
- **Partner revenue share.** `partners` computes what is owed per partner and currency from local-currency net, so FX does not leak into the share.
- **Invariants.** `check` fails if a transaction has no journal line, a document does not balance, a currency total differs between transactions and journal, or a line's count does not match its drill-down.

SQL does the real work: the aggregation is one `INSERT ... SELECT ... GROUP BY` and the drill-down is a join on the key stamped on each transaction. See `ledger.go` and `schema.sql`.

## Events: prove every one arrived

`stream` ingests partitioned charge events (subscriptions billed monthly) and proves nothing was lost, invented or billed twice. Delivery is a simulated at-least-once log with drops, duplicates, reordering and in-flight changes; the data is synthetic.

```
go run . stream -partitions 32 -events 375000 -replay-fail 0.3 -max-replays 8
```

```
window 2026-12-11 (UTC), revenue due by 2026-12-12T05:00:00Z
published by sender     12000000 events in 32 partitions
delivered to consumers  12120117 (duplicates dropped by sequence number: 120119)
unique received         11999998
replayed after gaps     11951 events
partitions              0 complete, 30 healed by replay, 2 with exceptions
charges                 11976118 billed once each (23880 producer retries skipped)
  partition 7: received 374999 of 375000, 1 missing range(s) first at seq 117401
  partition 15: received 374999 of 375000, 1 missing range(s) first at seq 239249
status                  closed_with_exceptions in 135.3s (89570 events/s)
```

How it knows:

- **Sequence numbers.** Every event carries a per-partition sequence number with no gaps at the source. A `Tracker` keeps a high-water mark plus the few numbers that arrived early, so a duplicate is recognised and a gap is a list of ranges. Memory follows the reorder window, not the event count.
- **Manifests.** The sender publishes, per partition and UTC day, the event count, last sequence number and two order-independent sums (a hash of every field, and the amount). A partition is complete only when the count, the sequence and both sums match. If every sequence number arrived but the sums differ, an event changed in flight, and that is reported as a content mismatch.
- **Replay.** Missing ranges are re-read from the retained log. If the source cannot answer within the attempt limit, the partition closes as an exception that lists what is missing.
- **Billing once.** Transport duplicates are dropped by sequence number. A producer retry has a new sequence number but the same subscription and month, so `charges` has a primary key on that pair and keeps the first. Raw events are landed as they arrived, and `charges` is built from them in one SQL statement (ELT).
- **The 5 hour deadline.** Revenue is due 5 hours after the UTC day ends. `closeflow/` has the Temporal workflow that waits for each partition's proof by signal and, at the deadline, builds revenue from what is proven and lists the rest as exceptions. A second workflow bills one subscription month after month with a stable key per month and continues as new every 12 months.
- **Second opinion.** `python3 tools/audit.py ledger.db` recomputes every manifest from the stored rows with a separate implementation. It exits 0 when all match, 2 when it agrees with the ingest that some partitions are incomplete, 1 when they disagree. A one-row change in the database is caught (CI does this on purpose).

Goroutines and channels: one delivery goroutine and one worker per partition, each worker owns its tracker (no locks), and all workers send batches over a channel to one database writer.

Receivers: `Event`, `ChargeKey` and `Manifest` are small immutable values with value receivers, so a method can never change the caller's copy. `Tracker` and `Report` accumulate state and use pointer receivers. `TestReceiverSemantics` shows the difference.

At volume, on one laptop with other builds running: 12,000,000 events over 32 partitions with 30% replay failures and 8 attempts took 135 s end to end (about 590 MB peak memory). Two partitions ended one event short and closed as exceptions, and `tools/audit.py` agreed with the Go side on exactly those two. It is one machine and one run, and SQLite stands in for the OLTP database. For a quick first run use `go run . stream -events 31250`, which is 1,000,000 events in a few seconds.

BI: `export-bi` writes a star schema (`fact_revenue`, `dim_period`, `completeness`, `window_close`) as CSV, and `bi/measures.dax` holds the measures for Power BI. I have not opened it in Power BI Desktop, so treat the measures as untested.

The close board in `web/` (React and Vite) shows the partitions, the three equations that must hold and the time budget from real runs of the Go ingest.

Infrastructure: the Pulumi program now also declares an Event Hubs namespace with the Kafka endpoint on, a 32-partition hub with 7-day retention, and a consumer group. It was never applied to a subscription.

## Azure and Pulumi

`infra/` is a Pulumi Go program that declares a resource group, a PostgreSQL flexible server (the database you would move to at volume) and an AKS cluster. Its tests run Pulumi's mock engine, so they check what gets declared and that a missing `pgAdminPassword` is a clear error. I have not run `pulumi up` or `pulumi preview` against an Azure subscription, so the SKUs and sizes are untested defaults.

```
cd infra
CGO_ENABLED=0 go test ./...
pulumi config set --secret pgAdminPassword <value>
```

## Tests

```
go test ./...
```

They cover: consistency after aggregate, an orphaned transaction and a one-cent tampered line both caught by `check`, shortfall detection, drill-down summing to the deposit, refund signs, SAP export balance (including that a one-cent difference is detected), and money formatting.

## Not here

Real SAP connectivity, IDoc or OData posting, an AKS job manifest, a live Kafka or Temporal cluster (the workflows run in Temporal's test environment), events that arrive after a window has closed, repair of an event that changed in flight (it is detected, not fixed), and anything near 50 million transactions a day. SQLite is the demo database. At that volume you would partition by day and run the aggregate per partition.
