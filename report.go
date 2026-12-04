package main

import (
	"database/sql"
	"encoding/csv"
	"fmt"
	"io"
	"strings"
)

// traceDeposit answers "we got X in the bank, what is it made of": batch, journal lines, transactions.
func traceDeposit(db *sql.DB, w io.Writer, batch string) error {
	var cur string
	var amount int64
	if err := db.QueryRow(`SELECT currency, amount FROM bank_deposits WHERE psp_batch = ?`, batch).Scan(&cur, &amount); err != nil {
		return fmt.Errorf("deposit %q: %w", batch, err)
	}
	e := exponent(cur)
	fmt.Fprintf(w, "Deposit %s  %s %s\n", batch, money(amount, e), cur)
	rows, err := db.Query(`SELECT j.doc, j.country, j.product, j.tax_code, COUNT(*), SUM(t.gross)
		FROM transactions t JOIN journal_lines j ON j.id = t.line_id WHERE t.psp_batch = ?
		GROUP BY j.id ORDER BY j.country, j.product`, batch)
	if err != nil {
		return err
	}
	defer rows.Close()
	var total, n int64
	for rows.Next() {
		var doc, country, product, tax string
		var cnt, sum int64
		if err := rows.Scan(&doc, &country, &product, &tax, &cnt, &sum); err != nil {
			return err
		}
		fmt.Fprintf(w, "  %-14s %s %-13s tax %-6s %6d txns %14s\n", doc, country, product, tax, cnt, money(sum, e))
		total, n = total+sum, n+cnt
	}
	if err := rows.Err(); err != nil {
		return err
	}
	fmt.Fprintf(w, "  %d transactions sum to %s %s", n, money(total, e), cur)
	if total == amount {
		fmt.Fprintln(w, "  matches the deposit")
	} else {
		fmt.Fprintf(w, "  DIFFERS from the deposit by %s\n", money(amount-total, e))
	}
	return nil
}

// traceTxn follows one transaction from payment to journal document to bank deposit.
func traceTxn(db *sql.DB, w io.Writer, id string) error {
	var (
		day, country, cur, taxCode, kind, product, batch string
		gross, tax                                       int64
		partner                                          sql.NullString
		lineID                                           sql.NullInt64
	)
	err := db.QueryRow(`SELECT posted_on, country, currency, tax_code, kind, product, partner, psp_batch, gross, tax, line_id
		FROM transactions WHERE id = ?`, id).Scan(&day, &country, &cur, &taxCode, &kind, &product, &partner, &batch, &gross, &tax, &lineID)
	if err != nil {
		return fmt.Errorf("transaction %q: %w", id, err)
	}
	e := exponent(cur)
	fmt.Fprintf(w, "1. Customer paid     %s %s (%s %s, tax %s at %s) on %s in %s\n", money(gross, e), cur, kind, product, money(tax, e), taxCode, day, country)
	if partner.Valid {
		fmt.Fprintf(w, "   Partner           %s\n", partner.String)
	}
	if lineID.Valid {
		var doc string
		var cnt, gu, tu, nu int64
		if err := db.QueryRow(`SELECT doc, txn_count, gross_usd, tax_usd, net_usd FROM journal_lines WHERE id = ?`, lineID.Int64).Scan(&doc, &cnt, &gu, &tu, &nu); err != nil {
			return err
		}
		fmt.Fprintf(w, "2. Journal line      %s line %d, %d txns, USD gross %s = revenue %s + tax %s\n", doc, lineID.Int64, cnt, money(gu, 2), money(nu, 2), money(tu, 2))
	} else {
		fmt.Fprintln(w, "2. Journal line      not aggregated yet")
	}
	var amount int64
	var vdate string
	switch err := db.QueryRow(`SELECT amount, value_date FROM bank_deposits WHERE psp_batch = ?`, batch).Scan(&amount, &vdate); err {
	case nil:
		fmt.Fprintf(w, "3. Bank deposit      %s %s %s on %s\n", batch, money(amount, e), cur, vdate)
	case sql.ErrNoRows:
		fmt.Fprintf(w, "3. Bank deposit      %s not settled yet\n", batch)
	default:
		return err
	}
	return nil
}

// sapRow is one posting line. Field names follow SAP FI document fields; nothing here talks to SAP.
type sapRow struct {
	Belnr, Budat, Shkzg, Hkont, Mwskz, Prctr string
	Wrbtr                                    int64
}

const (
	glClearing = "113000" // payment processor clearing
	glRevenue  = "400000"
	glTax      = "220000"
)

// sapRows builds balanced postings per document: debit clearing, credit revenue and tax payable.
func sapRows(db *sql.DB) ([]sapRow, error) {
	rows, err := db.Query(`
		SELECT doc, posted_on, '` + glClearing + `', '', country, SUM(gross_usd) FROM journal_lines GROUP BY doc, country
		UNION ALL SELECT doc, posted_on, '` + glRevenue + `', '', country, -SUM(net_usd) FROM journal_lines GROUP BY doc, country
		UNION ALL SELECT doc, posted_on, '` + glTax + `', tax_code, country, -SUM(tax_usd) FROM journal_lines GROUP BY doc, country, tax_code
		ORDER BY 1, 5, 3, 4`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []sapRow
	for rows.Next() {
		var r sapRow
		var amt int64
		if err := rows.Scan(&r.Belnr, &r.Budat, &r.Hkont, &r.Mwskz, &r.Prctr, &amt); err != nil {
			return nil, err
		}
		r.Shkzg = "S" // debit
		if amt < 0 {
			r.Shkzg, amt = "H", -amt // credit
		}
		r.Wrbtr = amt
		out = append(out, r)
	}
	return out, rows.Err()
}

// balanced verifies debits equal credits in every document.
func balanced(rows []sapRow) error {
	sum := map[string]int64{}
	for _, r := range rows {
		if r.Shkzg == "S" {
			sum[r.Belnr] += r.Wrbtr
		} else {
			sum[r.Belnr] -= r.Wrbtr
		}
	}
	for d, v := range sum {
		if v != 0 {
			return fmt.Errorf("document %s is out of balance by %d", d, v)
		}
	}
	return nil
}

func exportSAP(db *sql.DB, w io.Writer) (int, error) {
	rows, err := sapRows(db)
	if err != nil {
		return 0, err
	}
	if err := balanced(rows); err != nil {
		return 0, err
	}
	cw := csv.NewWriter(w)
	cw.Write([]string{"BUKRS", "BELNR", "BUZEI", "BLART", "BUDAT", "WAERS", "SHKZG", "HKONT", "WRBTR", "MWSKZ", "PRCTR", "XBLNR", "SGTXT"})
	line, prev := 0, ""
	for _, r := range rows {
		if r.Belnr != prev {
			line, prev = 0, r.Belnr
		}
		line++
		cw.Write([]string{"1000", r.Belnr, fmt.Sprintf("%03d", line), "SA", r.Budat, "USD", r.Shkzg, r.Hkont,
			money(r.Wrbtr, 2), r.Mwskz, r.Prctr, r.Belnr, "Daily store settlement " + strings.TrimPrefix(r.Belnr, "JE-")})
	}
	cw.Flush()
	return len(rows), cw.Error()
}

// partnerReport computes revenue share owed per partner and currency, from local-currency net.
func partnerReport(db *sql.DB, w io.Writer) error {
	rows, err := db.Query(`SELECT t.partner, t.currency, p.share_bps, COUNT(*), SUM(t.gross - t.tax)
		FROM transactions t JOIN partners p ON p.code = t.partner GROUP BY t.partner, t.currency ORDER BY t.partner, t.currency`)
	if err != nil {
		return err
	}
	defer rows.Close()
	fmt.Fprintf(w, "%-10s %-4s %6s %8s %16s %16s\n", "partner", "cur", "share", "txns", "net", "owed")
	for rows.Next() {
		var p, cur string
		var bps, n, net int64
		if err := rows.Scan(&p, &cur, &bps, &n, &net); err != nil {
			return err
		}
		owed := (net*bps + sign(net)*5000) / 10000
		e := exponent(cur)
		fmt.Fprintf(w, "%-10s %-4s %5.1f%% %8d %16s %16s\n", p, cur, float64(bps)/100, n, money(net, e), money(owed, e))
	}
	return rows.Err()
}

func sign(v int64) int64 {
	if v < 0 {
		return -1
	}
	return 1
}
