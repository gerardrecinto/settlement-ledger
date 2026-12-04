package main

import (
	"database/sql"
	_ "embed"
	"fmt"
	"math/rand"
	"time"

	_ "modernc.org/sqlite"
)

//go:embed schema.sql
var schema string

func open(path string) (*sql.DB, error) {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1) // in-memory databases are per connection
	if _, err := db.Exec(schema); err != nil {
		return nil, fmt.Errorf("apply schema: %w", err)
	}
	return db, nil
}

type market struct {
	country, currency, taxCode string
	taxBps                     int64
}

var markets = []market{
	{"US", "USD", "S0825", 825},
	{"GB", "GBP", "V20", 2000},
	{"DE", "EUR", "V19", 1900},
	{"FR", "EUR", "V20", 2000},
	{"JP", "JPY", "J10", 1000},
	{"CA", "CAD", "G5", 500},
}

var fx = map[string]int64{
	"USD": 1_000_000, "GBP": 1_270_000, "EUR": 1_080_000, "JPY": 670_000, "CAD": 730_000,
}

type product struct {
	name     string
	usdCents int64
	partner  bool
}

var products = []product{
	{"game", 6999, true}, {"addon", 999, true}, {"subscription", 999, false}, {"currency", 1999, false},
}

var partnerTerms = []struct {
	code string
	bps  int64
}{{"PARTNER-A", 3000}, {"PARTNER-B", 2000}, {"PARTNER-C", 4000}}

// gen loads n synthetic transactions spread over days starting at start. About 3% are refunds.
func gen(db *sql.DB, n, days int, seed int64, start time.Time) error {
	rng := rand.New(rand.NewSource(seed))
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for c, ppm := range fx {
		if _, err := tx.Exec(`INSERT OR REPLACE INTO fx_rates VALUES (?, ?)`, c, ppm); err != nil {
			return err
		}
	}
	for _, p := range partnerTerms {
		if _, err := tx.Exec(`INSERT OR REPLACE INTO partners VALUES (?, ?)`, p.code, p.bps); err != nil {
			return err
		}
	}
	st, err := tx.Prepare(`INSERT INTO transactions (id, posted_on, country, currency, gross, tax, tax_code, kind, product, partner, psp_batch)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`)
	if err != nil {
		return err
	}
	defer st.Close()
	for i := 0; i < n; i++ {
		m := markets[rng.Intn(len(markets))]
		p := products[rng.Intn(len(products))]
		day := start.AddDate(0, 0, rng.Intn(days)).Format("2006-01-02")
		net := (p.usdCents*1_000_000 + fx[m.currency]/2) / fx[m.currency]
		tax := (net*m.taxBps + 5000) / 10000
		gross := net + tax
		kind, id := "sale", fmt.Sprintf("T%08d", i)
		if rng.Intn(100) < 3 {
			kind, id, gross, tax = "refund", fmt.Sprintf("R%08d", i), -gross, -tax
		}
		var partner any
		if p.partner {
			partner = partnerTerms[rng.Intn(len(partnerTerms))].code
		}
		if _, err := st.Exec(id, day, m.country, m.currency, gross, tax, m.taxCode, kind, p.name, partner,
			"PSP-"+day+"-"+m.currency); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// aggregate turns transactions into journal lines and stamps each transaction with its line.
// USD is rounded half away from zero on gross and tax, and net is the difference, so documents balance.
func aggregate(db *sql.DB) (int64, error) {
	tx, err := db.Begin()
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`UPDATE transactions SET line_id = NULL`); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(`DELETE FROM journal_lines`); err != nil {
		return 0, err
	}
	const usd = `((%s * r.usd_ppm + CASE WHEN %s < 0 THEN -500000 ELSE 500000 END) / 1000000)`
	g, t := fmt.Sprintf(usd, "s.gross", "s.gross"), fmt.Sprintf(usd, "s.tax", "s.tax")
	q := `INSERT INTO journal_lines (doc, posted_on, country, currency, tax_code, product, txn_count,
			gross, tax, net, gross_usd, tax_usd, net_usd)
		SELECT 'JE-' || s.posted_on, s.posted_on, s.country, s.currency, s.tax_code, s.product, s.n,
			s.gross, s.tax, s.gross - s.tax, ` + g + `, ` + t + `, ` + g + ` - ` + t + `
		FROM (SELECT posted_on, country, currency, tax_code, product, COUNT(*) n, SUM(gross) gross, SUM(tax) tax
			FROM transactions GROUP BY posted_on, country, currency, tax_code, product) s
		JOIN fx_rates r ON r.currency = s.currency`
	if _, err := tx.Exec(q); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(`UPDATE transactions SET line_id = (SELECT j.id FROM journal_lines j
		WHERE j.posted_on = transactions.posted_on AND j.country = transactions.country AND j.currency = transactions.currency
		AND j.tax_code = transactions.tax_code AND j.product = transactions.product)`); err != nil {
		return 0, err
	}
	var lines int64
	if err := tx.QueryRow(`SELECT COUNT(*) FROM journal_lines`).Scan(&lines); err != nil {
		return 0, err
	}
	return lines, tx.Commit()
}

// settle records what the bank received per PSP batch. shortfall withholds that many minor units
// from the first batch, the way a processor fee or chargeback would.
func settle(db *sql.DB, shortfall int64) error {
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`DELETE FROM bank_deposits`); err != nil {
		return err
	}
	if _, err := tx.Exec(`INSERT INTO bank_deposits (psp_batch, currency, amount, value_date)
		SELECT psp_batch, currency, SUM(gross), date(MIN(posted_on), '+2 day') FROM transactions GROUP BY psp_batch ORDER BY psp_batch`); err != nil {
		return err
	}
	if shortfall > 0 {
		if _, err := tx.Exec(`UPDATE bank_deposits SET amount = amount - ? WHERE id = (SELECT MIN(id) FROM bank_deposits)`, shortfall); err != nil {
			return err
		}
	}
	return tx.Commit()
}

type exception struct {
	Batch, Currency  string
	Expected, Actual int64
	Txns             int64
}

// reconcile compares each deposit to the sum of the transactions in its batch.
func reconcile(db *sql.DB) (matched int, bad []exception, err error) {
	rows, err := db.Query(`SELECT d.psp_batch, d.currency, d.amount, SUM(t.gross), COUNT(*)
		FROM bank_deposits d JOIN transactions t ON t.psp_batch = d.psp_batch GROUP BY d.psp_batch ORDER BY d.psp_batch`)
	if err != nil {
		return 0, nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var e exception
		if err := rows.Scan(&e.Batch, &e.Currency, &e.Actual, &e.Expected, &e.Txns); err != nil {
			return 0, nil, err
		}
		if e.Actual == e.Expected {
			matched++
		} else {
			bad = append(bad, e)
		}
	}
	return matched, bad, rows.Err()
}

// check returns a list of broken invariants. An empty list means the ledger is consistent.
func check(db *sql.DB) ([]string, error) {
	var out []string
	one := func(q string, args ...any) (int64, error) {
		var v int64
		return v, db.QueryRow(q, args...).Scan(&v)
	}
	if v, err := one(`SELECT COUNT(*) FROM transactions WHERE line_id IS NULL`); err != nil {
		return nil, err
	} else if v > 0 {
		out = append(out, fmt.Sprintf("%d transactions are not in any journal line (run aggregate)", v))
	}
	if v, err := one(`SELECT COUNT(*) FROM (SELECT doc FROM journal_lines GROUP BY doc
		HAVING SUM(gross_usd) != SUM(net_usd) + SUM(tax_usd))`); err != nil {
		return nil, err
	} else if v > 0 {
		out = append(out, fmt.Sprintf("%d journal documents do not balance", v))
	}
	if v, err := one(`SELECT COUNT(*) FROM (SELECT t.currency FROM
		(SELECT currency, SUM(gross) g FROM transactions GROUP BY currency) t
		JOIN (SELECT currency, SUM(gross) g FROM journal_lines GROUP BY currency) j USING (currency) WHERE t.g != j.g)`); err != nil {
		return nil, err
	} else if v > 0 {
		out = append(out, fmt.Sprintf("%d currencies where journal lines differ from transactions", v))
	}
	if v, err := one(`SELECT COUNT(*) FROM journal_lines j WHERE txn_count != (SELECT COUNT(*) FROM transactions t WHERE t.line_id = j.id)`); err != nil {
		return nil, err
	} else if v > 0 {
		out = append(out, fmt.Sprintf("%d journal lines whose transaction count does not match the drill-down", v))
	}
	return out, nil
}

// money formats minor units as a decimal string for a currency with the given exponent.
func money(minor int64, exp int) string {
	sign := ""
	if minor < 0 {
		sign, minor = "-", -minor
	}
	if exp == 0 {
		return fmt.Sprintf("%s%d", sign, minor)
	}
	p := int64(1)
	for i := 0; i < exp; i++ {
		p *= 10
	}
	return fmt.Sprintf("%s%d.%0*d", sign, minor/p, exp, minor%p)
}

func exponent(cur string) int {
	if cur == "JPY" {
		return 0
	}
	return 2
}
