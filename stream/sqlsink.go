package stream

import (
	"database/sql"
	_ "embed"
	"fmt"
	"strconv"
)

//go:embed schema.sql
var schema string

// SQLSink lands events in raw_events. INSERT OR IGNORE on (partition, seq) is a second line of
// defence behind the tracker: a duplicate that slipped past still cannot be stored twice.
type SQLSink struct {
	db   *sql.DB
	stmt *sql.Stmt
}

func NewSQLSink(db *sql.DB) (*SQLSink, error) {
	if _, err := db.Exec(schema); err != nil {
		return nil, err
	}
	st, err := db.Prepare(`INSERT OR IGNORE INTO raw_events (partition, seq, sub, period, amount) VALUES (?,?,?,?,?)`)
	if err != nil {
		return nil, err
	}
	return &SQLSink{db: db, stmt: st}, nil
}

func (s *SQLSink) Write(b []Event) error {
	tx, err := s.db.Begin()
	if err != nil {
		return err
	}
	st := tx.Stmt(s.stmt)
	for _, e := range b {
		if _, err := st.Exec(e.Partition, e.Seq, e.Sub, e.Period, e.Amount); err != nil {
			tx.Rollback()
			return err
		}
	}
	return tx.Commit()
}

func (s *SQLSink) Close() error { return s.stmt.Close() }

// Finalize records the manifests and exceptions, then builds charges from raw_events in SQL.
// A producer retry has a new sequence number but the same (sub, period); the primary key on
// charges keeps the first one, so a customer is billed once however often the producer retried.
func Finalize(db *sql.DB, rep *Report) (charges, retries int64, err error) {
	tx, err := db.Begin()
	if err != nil {
		return 0, 0, err
	}
	defer tx.Rollback()
	for _, p := range rep.Partitions {
		m := p.Manifest
		if _, err = tx.Exec(`INSERT OR REPLACE INTO manifests VALUES (?,?,?,?,?,?,?)`,
			m.Window, p.Partition, m.Count, m.LastSeq, strconv.FormatUint(m.FpSum, 10), m.AmountSum, p.Status); err != nil {
			return
		}
		for _, g := range p.MissingFinal {
			if _, err = tx.Exec(`INSERT INTO stream_exceptions VALUES (?,?,?,?,?)`, m.Window, p.Partition, "missing", g.From, g.To); err != nil {
				return
			}
		}
		if len(p.MissingFinal) == 0 && !p.ContentOK {
			if _, err = tx.Exec(`INSERT INTO stream_exceptions VALUES (?,?,?,NULL,NULL)`, m.Window, p.Partition, "content_mismatch"); err != nil {
				return
			}
		}
	}
	if _, err = tx.Exec(`INSERT OR IGNORE INTO charges SELECT sub, period, amount, partition, seq FROM raw_events ORDER BY partition, seq`); err != nil {
		return
	}
	var raw, revenue int64
	if err = tx.QueryRow(`SELECT count(*), coalesce(sum(amount),0) FROM charges`).Scan(&charges, &revenue); err != nil {
		return
	}
	if err = tx.QueryRow(`SELECT count(*) FROM raw_events`).Scan(&raw); err != nil {
		return
	}
	retries = raw - charges
	if _, err = tx.Exec(`INSERT OR REPLACE INTO window_close VALUES (?,?,?,?,?)`, rep.Window, rep.Deadline, rep.Closed, charges, revenue); err != nil {
		return
	}
	if err = tx.Commit(); err != nil {
		return 0, 0, fmt.Errorf("commit: %w", err)
	}
	return
}
