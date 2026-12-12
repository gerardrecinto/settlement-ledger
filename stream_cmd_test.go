package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestStreamThenExportBI(t *testing.T) {
	dir := t.TempDir()
	db := filepath.Join(dir, "l.db")
	if err := streamMain(db, "stream", []string{"-partitions", "4", "-events", "3000", "-replay-fail", "0"}); err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "bi")
	if err := streamMain(db, "export-bi", []string{"-dir", out}); err != nil {
		t.Fatal(err)
	}
	for f, head := range map[string]string{
		"fact_revenue.csv": "period,plan_minor,charges,revenue_minor",
		"dim_period.csv":   "period,year,month,quarter",
		"completeness.csv": "window,partition,published,last_seq,status",
		"window_close.csv": "window,deadline,status,charges,revenue_minor",
	} {
		b, err := os.ReadFile(filepath.Join(out, f))
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(string(b), head+"\n") || strings.Count(string(b), "\n") < 2 {
			t.Fatalf("%s: %q", f, b)
		}
	}
}

func TestStreamRejectsBadInput(t *testing.T) {
	db := filepath.Join(t.TempDir(), "l.db")
	if err := streamMain(db, "stream", []string{"-day", "yesterday"}); err == nil || !strings.Contains(err.Error(), "2026-12-11") {
		t.Fatalf("want a message showing the date format, got %v", err)
	}
	if err := streamMain(db, "stream", []string{"-sink", "kafka"}); err == nil {
		t.Fatal("unknown sink")
	}
	if err := streamMain(filepath.Join(t.TempDir(), "empty.db"), "export-bi", []string{"-dir", t.TempDir()}); err == nil || !strings.Contains(err.Error(), "stream command") {
		t.Fatalf("want a next step, got %v", err)
	}
}
