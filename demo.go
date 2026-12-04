package main

import (
	"database/sql"
	"fmt"
	"os"
	"strings"
	"time"
)

func printReconcile(db *sql.DB) error {
	matched, bad, err := reconcile(db)
	if err != nil {
		return err
	}
	fmt.Printf("%d deposits match their transactions, %d do not match\n", matched, len(bad))
	for _, e := range bad {
		x := exponent(e.Currency)
		fmt.Printf("  %s  expected %s, bank received %s, short by %s %s (%d txns in the batch)\n",
			e.Batch, money(e.Expected, x), money(e.Actual, x), money(e.Expected-e.Actual, x), e.Currency, e.Txns)
	}
	return nil
}

func printCheck(db *sql.DB) error {
	problems, err := check(db)
	if err != nil {
		return err
	}
	if len(problems) == 0 {
		fmt.Println("ledger is consistent: every transaction is in a journal line, every document balances")
		return nil
	}
	for _, p := range problems {
		fmt.Println("FAIL", p)
	}
	return fmt.Errorf("%d invariants broken", len(problems))
}

func step(title string) { fmt.Printf("\n== %s\n", title) }

// demo runs the whole pipeline on an in-memory database and prints what an accountant would ask for.
func demo(db *sql.DB, n int) error {
	t := time.Now()
	step(fmt.Sprintf("1. Load %d transactions (6 countries, 5 currencies, VAT and sales tax, 3%% refunds)", n))
	if err := gen(db, n, 7, 1, start); err != nil {
		return err
	}
	fmt.Println("loaded in", time.Since(t).Round(time.Millisecond))

	step("2. Aggregate into journal lines")
	t = time.Now()
	lines, err := aggregate(db)
	if err != nil {
		return err
	}
	fmt.Printf("%d transactions became %d journal lines in %s\n", n, lines, time.Since(t).Round(time.Millisecond))

	step("3. Settle with the bank, one deposit comes in short by 12.50 (processor fee)")
	if err := settle(db, 1250); err != nil {
		return err
	}
	if err := printReconcile(db); err != nil {
		return err
	}

	step("4. Drill down: what is in the USD deposit for 2026-11-03?")
	if err := traceDeposit(db, os.Stdout, "PSP-2026-11-03-USD"); err != nil {
		return err
	}

	step("5. Audit trace for one transaction")
	var id string
	if err := db.QueryRow(`SELECT id FROM transactions WHERE partner IS NOT NULL AND kind = 'sale' AND currency = 'EUR' ORDER BY id LIMIT 1`).Scan(&id); err != nil {
		return err
	}
	fmt.Println("transaction", id)
	if err := traceTxn(db, os.Stdout, id); err != nil {
		return err
	}

	step("6. SAP-shaped journal export (first 8 rows, USD)")
	var sb strings.Builder
	rows, err := exportSAP(db, &sb)
	if err != nil {
		return err
	}
	for i, l := range strings.Split(sb.String(), "\n") {
		if i > 8 {
			break
		}
		fmt.Println(l)
	}
	fmt.Printf("%d postings, every document debits equal credits\n", rows)

	step("7. Partner revenue share (local currency, net of tax)")
	if err := partnerReport(db, os.Stdout); err != nil {
		return err
	}

	step("8. Invariants")
	return printCheck(db)
}
