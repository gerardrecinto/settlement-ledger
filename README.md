# settlement-ledger

[![ci](https://github.com/gerardrecinto/settlement-ledger/actions/workflows/ci.yml/badge.svg)](https://github.com/gerardrecinto/settlement-ledger/actions/workflows/ci.yml) [**Live demo and walkthrough**](https://gerardrecinto.github.io/settlement-ledger/)

Turns payment transactions into balanced journal entries, explains every bank deposit down to the transactions inside it, traces any single payment end to end, and writes a SAP-shaped journal file. Go and SQLite, with a Pulumi program for the Azure side.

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

Real SAP connectivity, IDoc or OData posting, an AKS job manifest, idempotent re-runs against a live Postgres, late-arriving data, and anything near 50 million transactions a day. SQLite is the demo database. At that volume you would partition by day and run the aggregate per partition.
