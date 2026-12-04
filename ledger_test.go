package main

import (
	"bytes"
	"database/sql"
	"strings"
	"testing"
	"time"
)

func loaded(t *testing.T, n int) *sql.DB {
	t.Helper()
	db, err := open(":memory:")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if err := gen(db, n, 5, 7, time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}
	if _, err := aggregate(db); err != nil {
		t.Fatal(err)
	}
	return db
}

func TestLedgerIsConsistentAfterAggregate(t *testing.T) {
	db := loaded(t, 5000)
	problems, err := check(db)
	if err != nil || len(problems) != 0 {
		t.Fatalf("problems=%v err=%v", problems, err)
	}
}

func TestCheckCatchesOrphanTransaction(t *testing.T) {
	db := loaded(t, 1000)
	if _, err := db.Exec(`UPDATE transactions SET line_id = NULL WHERE id = (SELECT MIN(id) FROM transactions)`); err != nil {
		t.Fatal(err)
	}
	problems, _ := check(db)
	if len(problems) == 0 {
		t.Fatal("expected a broken invariant")
	}
}

func TestCheckCatchesTamperedJournalLine(t *testing.T) {
	db := loaded(t, 1000)
	if _, err := db.Exec(`UPDATE journal_lines SET net_usd = net_usd + 1 WHERE id = (SELECT MIN(id) FROM journal_lines)`); err != nil {
		t.Fatal(err)
	}
	problems, _ := check(db)
	if len(problems) == 0 || !strings.Contains(problems[0], "balance") {
		t.Fatalf("expected an unbalanced document, got %v", problems)
	}
}

func TestSettleAndReconcileFindsShortfall(t *testing.T) {
	db := loaded(t, 3000)
	if err := settle(db, 0); err != nil {
		t.Fatal(err)
	}
	if _, bad, _ := reconcile(db); len(bad) != 0 {
		t.Fatalf("clean settlement should match, got %v", bad)
	}
	if err := settle(db, 777); err != nil {
		t.Fatal(err)
	}
	matched, bad, _ := reconcile(db)
	if len(bad) != 1 || bad[0].Expected-bad[0].Actual != 777 || matched == 0 {
		t.Fatalf("matched=%d bad=%v", matched, bad)
	}
}

func TestDepositDrillDownSumsToDeposit(t *testing.T) {
	db := loaded(t, 3000)
	if err := settle(db, 0); err != nil {
		t.Fatal(err)
	}
	var batch string
	if err := db.QueryRow(`SELECT psp_batch FROM bank_deposits ORDER BY id LIMIT 1`).Scan(&batch); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := traceDeposit(db, &buf, batch); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "matches the deposit") {
		t.Fatalf("drill-down did not match:\n%s", buf.String())
	}
}

func TestRefundsAreNegativeAndNetAgainstSales(t *testing.T) {
	db := loaded(t, 5000)
	var neg, wrong int
	db.QueryRow(`SELECT COUNT(*) FROM transactions WHERE kind = 'refund' AND gross < 0 AND tax <= 0`).Scan(&neg)
	db.QueryRow(`SELECT COUNT(*) FROM transactions WHERE (kind = 'refund') != (gross < 0)`).Scan(&wrong)
	if neg == 0 || wrong != 0 {
		t.Fatalf("refunds negative=%d inconsistent=%d", neg, wrong)
	}
}

func TestSAPExportBalancesPerDocument(t *testing.T) {
	db := loaded(t, 5000)
	var buf bytes.Buffer
	n, err := exportSAP(db, &buf)
	if err != nil || n == 0 {
		t.Fatalf("n=%d err=%v", n, err)
	}
	rows, _ := sapRows(db)
	if err := balanced(rows); err != nil {
		t.Fatal(err)
	}
	rows[0].Wrbtr++
	if balanced(rows) == nil {
		t.Fatal("balanced() missed a one-cent difference")
	}
}

func TestMoney(t *testing.T) {
	for _, c := range []struct {
		in   int64
		exp  int
		want string
	}{{12345, 2, "123.45"}, {-5, 2, "-0.05"}, {0, 2, "0.00"}, {900, 0, "900"}} {
		if got := money(c.in, c.exp); got != c.want {
			t.Errorf("money(%d,%d)=%s want %s", c.in, c.exp, got, c.want)
		}
	}
}
