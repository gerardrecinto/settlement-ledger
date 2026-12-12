package main

import (
	"database/sql"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/gerardrecinto/settlement-ledger/stream"
)

// streamMain runs the event ingest and completeness proof, or exports the BI tables.
func streamMain(path, cmd string, args []string) error {
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	parts := fs.Int("partitions", 32, "partitions")
	events := fs.Uint64("events", 31250, "events per partition (partitions x events = total)")
	day := fs.String("day", "2026-12-11", "UTC day of the window")
	drop := fs.Float64("drop", 0.001, "chance an event is lost on first delivery")
	dup := fs.Float64("dup", 0.01, "chance an event is delivered twice")
	corrupt := fs.Float64("corrupt", 0, "chance an event arrives with a changed amount")
	reorder := fs.Int("reorder", 64, "shuffle events within blocks of this size")
	replayFail := fs.Float64("replay-fail", 0.2, "chance a replay request returns nothing")
	retry := fs.Int("retry", 2, "per mille of charges the producer resends under a new sequence number")
	replays := fs.Int("max-replays", 5, "replay attempts per partition")
	sinkKind := fs.String("sink", "sql", "sql (write to -db) or count (no database)")
	asJSON := fs.Bool("json", false, "print the report as JSON")
	dir := fs.String("dir", "bi-out", "export-bi: output directory")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if cmd == "export-bi" {
		db, err := open(path)
		if err != nil {
			return err
		}
		defer db.Close()
		return exportBI(db, *dir)
	}
	d, err := time.Parse("2006-01-02", *day)
	if err != nil {
		return fmt.Errorf("-day must look like 2026-12-11: %w", err)
	}
	cfg := stream.Config{
		Window: stream.Window{Day: d}, Partitions: *parts, EventsPerPart: *events, MaxReplays: *replays, Seed: 1,
		Faults: stream.Faults{Drop: *drop, Dup: *dup, Corrupt: *corrupt, ReorderWindow: *reorder, ReplayFail: *replayFail, Retry: *retry},
	}
	var sink stream.Sink = &stream.CountSink{}
	var db *sql.DB
	if *sinkKind == "sql" {
		db, err = open(path)
		if err != nil {
			return err
		}
		defer db.Close()
		db.Exec(`PRAGMA journal_mode=WAL`)
		db.Exec(`PRAGMA synchronous=NORMAL`)
		s, err := stream.NewSQLSink(db)
		if err != nil {
			return err
		}
		defer s.Close()
		sink = s
	} else if *sinkKind != "count" {
		return fmt.Errorf("-sink must be sql or count")
	}
	rep, err := stream.Run(cfg, sink)
	if err != nil {
		return err
	}
	var charges, retries int64 = -1, -1
	if db != nil {
		if charges, retries, err = stream.Finalize(db, rep); err != nil {
			return err
		}
	}
	if *asJSON {
		out := struct {
			*stream.Report
			Charges int64 `json:"charges"`
			Retries int64 `json:"retry_charges_skipped"`
		}{rep, charges, retries}
		return json.NewEncoder(os.Stdout).Encode(out)
	}
	printStream(rep, charges, retries)
	return nil
}

func printStream(r *stream.Report, charges, retries int64) {
	by := map[string]int{}
	for _, p := range r.Partitions {
		by[p.Status]++
	}
	fmt.Printf("window %s (UTC), revenue due by %s\n", r.Window, r.Deadline)
	fmt.Printf("published by sender     %d events in %d partitions\n", r.Published, len(r.Partitions))
	fmt.Printf("delivered to consumers  %d (duplicates dropped by sequence number: %d)\n", r.Delivered, r.Duplicates)
	fmt.Printf("unique received         %d\n", r.UniqueStored)
	fmt.Printf("replayed after gaps     %d events\n", r.Replayed)
	fmt.Printf("partitions              %d complete, %d healed by replay, %d with exceptions\n", by["complete"], by["healed"], by["exception"])
	if charges >= 0 {
		fmt.Printf("charges                 %d billed once each (%d producer retries skipped)\n", charges, retries)
	}
	for _, p := range r.Partitions {
		if p.Status == "exception" {
			if len(p.MissingFinal) > 0 {
				fmt.Printf("  partition %d: received %d of %d, %d missing range(s) first at seq %d\n", p.Partition, p.Received, p.Expected, len(p.MissingFinal), p.MissingFinal[0].From)
			} else {
				fmt.Printf("  partition %d: all %d sequence numbers arrived but the checksum differs, an event changed in flight\n", p.Partition, p.Received)
			}
		}
	}
	fmt.Printf("status                  %s in %.1fs (%.0f events/s)\n", r.Closed, r.Seconds, r.EventsPerSec)
}

// exportBI is the ETL half: it reads the ledger, shapes a star schema in Go, and writes CSV that
// a BI tool loads. fact_revenue is charges by month and plan; completeness shows proof per partition.
func exportBI(db *sql.DB, dir string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	write := func(name string, header []string, q string) (int, error) {
		rows, err := db.Query(q)
		if err != nil {
			return 0, fmt.Errorf("%s: %w (run the stream command with -sink sql first)", name, err)
		}
		defer rows.Close()
		f, err := os.Create(filepath.Join(dir, name))
		if err != nil {
			return 0, err
		}
		defer f.Close()
		w := csv.NewWriter(f)
		w.Write(header)
		n := 0
		for rows.Next() {
			vals := make([]any, len(header))
			ptr := make([]any, len(header))
			for i := range vals {
				ptr[i] = &vals[i]
			}
			if err := rows.Scan(ptr...); err != nil {
				return 0, err
			}
			rec := make([]string, len(header))
			for i, v := range vals {
				switch x := v.(type) {
				case int64:
					rec[i] = strconv.FormatInt(x, 10)
				case string:
					rec[i] = x
				default:
					rec[i] = fmt.Sprint(x)
				}
			}
			w.Write(rec)
			n++
		}
		w.Flush()
		return n, w.Error()
	}
	files := []struct {
		name   string
		header []string
		q      string
	}{
		{"fact_revenue.csv", []string{"period", "plan_minor", "charges", "revenue_minor"},
			`SELECT period, amount, count(*), sum(amount) FROM charges GROUP BY period, amount ORDER BY period, amount`},
		{"dim_period.csv", []string{"period", "year", "month", "quarter"},
			`SELECT DISTINCT period, period/100, period%100, (period%100+2)/3 FROM charges ORDER BY period`},
		{"completeness.csv", []string{"window", "partition", "published", "last_seq", "status"},
			`SELECT win, partition, count, last_seq, status FROM manifests ORDER BY win, partition`},
		{"window_close.csv", []string{"window", "deadline", "status", "charges", "revenue_minor"},
			`SELECT win, deadline, status, charges, revenue FROM window_close ORDER BY win`},
	}
	for _, f := range files {
		n, err := write(f.name, f.header, f.q)
		if err != nil {
			return err
		}
		fmt.Printf("wrote %s (%d rows)\n", filepath.Join(dir, f.name), n)
	}
	return nil
}
