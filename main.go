package main

import (
	"bytes"
	"flag"
	"fmt"
	"os"
	"time"
)

const usage = `settlement-ledger: turn payment transactions into balanced journals, deposit drill-down and a SAP-shaped export.

usage: settlement-ledger [-db FILE] <command> [flags]

  demo                         run everything on fresh data and print the result
  gen [-n N] [-days D]         load synthetic transactions
  aggregate                    build journal lines and the drill-down keys
  settle [-short MINOR]        record bank deposits, optionally withholding MINOR from the first one
  reconcile                    compare deposits to their transactions
  trace -deposit BATCH | -txn ID
  export-sap [-out FILE]       write balanced postings as CSV
  partners                     revenue share owed per partner
  check                        verify the ledger invariants
  stream [-partitions P -events N -drop X -dup X -sink sql|count -json]
                               ingest events, prove every one arrived, bill each charge once
  export-bi [-dir D]           write star-schema CSV for a BI tool
`

func main() {
	global := flag.NewFlagSet("settlement-ledger", flag.ExitOnError)
	dbPath := global.String("db", "ledger.db", "SQLite file, or :memory:")
	global.Usage = func() { fmt.Fprint(os.Stderr, usage) }
	global.Parse(os.Args[1:])
	if global.NArg() == 0 {
		global.Usage()
		os.Exit(2)
	}
	if err := run(*dbPath, global.Arg(0), global.Args()[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

var start = time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)

func run(path, cmd string, args []string) error {
	if cmd == "stream" || cmd == "export-bi" {
		return streamMain(path, cmd, args)
	}
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	n := fs.Int("n", 100000, "transactions to generate")
	days := fs.Int("days", 7, "days to spread them over")
	short := fs.Int64("short", 0, "settle: minor units to withhold from the first deposit")
	dep := fs.String("deposit", "", "trace: PSP batch id")
	txn := fs.String("txn", "", "trace: transaction id")
	out := fs.String("out", "", "export-sap: output file (default stdout)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if cmd == "demo" {
		path = ":memory:"
	}
	db, err := open(path)
	if err != nil {
		return err
	}
	defer db.Close()
	w := os.Stdout
	switch cmd {
	case "gen":
		t := time.Now()
		if err := gen(db, *n, *days, 1, start); err != nil {
			return err
		}
		fmt.Fprintf(w, "loaded %d transactions in %s\n", *n, time.Since(t).Round(time.Millisecond))
	case "aggregate":
		t := time.Now()
		lines, err := aggregate(db)
		if err != nil {
			return err
		}
		fmt.Fprintf(w, "built %d journal lines in %s\n", lines, time.Since(t).Round(time.Millisecond))
	case "settle":
		return settle(db, *short)
	case "reconcile":
		return printReconcile(db)
	case "trace":
		switch {
		case *dep != "":
			return traceDeposit(db, w, *dep)
		case *txn != "":
			return traceTxn(db, w, *txn)
		}
		return fmt.Errorf("trace needs -deposit or -txn")
	case "export-sap":
		if *out == "" {
			_, err := exportSAP(db, w)
			return err
		}
		var buf bytes.Buffer
		rows, err := exportSAP(db, &buf)
		if err != nil {
			return err
		}
		fmt.Fprintf(w, "wrote %d postings to %s\n", rows, *out)
		return os.WriteFile(*out, buf.Bytes(), 0o644)
	case "partners":
		return partnerReport(db, w)
	case "check":
		return printCheck(db)
	case "demo":
		return demo(db, *n)
	default:
		fmt.Fprint(os.Stderr, usage)
		return fmt.Errorf("unknown command %q", cmd)
	}
	return nil
}
