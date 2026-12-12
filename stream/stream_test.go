package stream

import (
	"database/sql"
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

func cfg(f Faults) Config {
	return Config{Window: Window{Day: time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)}, Partitions: 4, EventsPerPart: 5000, Faults: f, MaxReplays: 5, Batch: 500, Seed: 7}
}

func TestTrackerDuplicatesGapsAndOrder(t *testing.T) {
	tr := NewTracker(0)
	for _, s := range []uint64{3, 1, 1, 5, 3} {
		tr.Observe(Event{Partition: 0, Seq: s})
	}
	if tr.Count() != 3 || tr.Duplicates() != 2 {
		t.Fatalf("count %d dups %d", tr.Count(), tr.Duplicates())
	}
	got := tr.Missing(7)
	want := []Range{{2, 2}, {4, 4}, {6, 7}}
	if len(got) != len(want) {
		t.Fatalf("missing %v", got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("missing %v want %v", got, want)
		}
	}
	tr.Observe(Event{Seq: 2})
	tr.Observe(Event{Seq: 4})
	if len(tr.pending) != 0 || tr.hwm != 5 {
		t.Fatalf("hwm %d pending %d: contiguous run should fold into the high-water mark", tr.hwm, len(tr.pending))
	}
}

func TestVerifyCatchesChangedContentWithCompleteSequence(t *testing.T) {
	w := Window{Day: time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)}
	m := manifestFor(w, 0, 100, 0)
	tr := NewTracker(0)
	for s := uint64(1); s <= 100; s++ {
		e := EventAt(0, s, 0)
		if s == 42 {
			e.Amount++
		}
		tr.Observe(e)
	}
	v := tr.Verify(m)
	if v.Complete || v.ContentOK || len(v.Missing) != 0 || v.Received != 100 {
		t.Fatalf("a changed event must fail the checksum even though every sequence number arrived: %+v", v)
	}
}

func TestEveryEventArrivesDespiteDropDupReorder(t *testing.T) {
	c := cfg(Faults{Drop: 0.01, Dup: 0.05, ReorderWindow: 32, ReplayFail: 0.3, Retry: 2})
	sink := &CountSink{}
	r, err := Run(c, sink)
	if err != nil {
		t.Fatal(err)
	}
	if r.Exceptions != 0 || r.Closed != "closed" {
		t.Fatalf("%+v", r)
	}
	if r.Published != 20000 || r.UniqueStored != 20000 || sink.N != 20000 {
		t.Fatalf("published %d unique %d written %d", r.Published, r.UniqueStored, sink.N)
	}
	if r.Delivered != r.UniqueStored+r.Duplicates {
		t.Fatalf("delivered %d unique %d dup %d", r.Delivered, r.UniqueStored, r.Duplicates)
	}
	healed := 0
	for _, p := range r.Partitions {
		if p.Status == "healed" {
			healed++
		}
	}
	if healed == 0 || r.Replayed == 0 {
		t.Fatalf("expected drops to be healed by replay, got %d healed", healed)
	}
}

func TestUnreplayableGapsCloseWithExceptions(t *testing.T) {
	r, err := Run(cfg(Faults{Drop: 0.01, ReplayFail: 1}), &CountSink{})
	if err != nil {
		t.Fatal(err)
	}
	if r.Closed != "closed_with_exceptions" || r.Exceptions != 4 {
		t.Fatalf("%s %d", r.Closed, r.Exceptions)
	}
	for _, p := range r.Partitions {
		if len(p.MissingFinal) == 0 {
			t.Fatalf("partition %d should list what is missing", p.Partition)
		}
	}
}

func TestCorruptionIsAnException(t *testing.T) {
	r, _ := Run(cfg(Faults{Corrupt: 0.001}), &CountSink{})
	if r.Exceptions == 0 {
		t.Fatal("changed amounts must not pass")
	}
	for _, p := range r.Partitions {
		if p.Status == "exception" && (p.ContentOK || len(p.MissingFinal) != 0) {
			t.Fatalf("expected a content-only failure: %+v", p)
		}
	}
}

func TestSQLBillsEachChargeOnce(t *testing.T) {
	db, _ := sql.Open("sqlite", ":memory:")
	db.SetMaxOpenConns(1)
	defer db.Close()
	s, err := NewSQLSink(db)
	if err != nil {
		t.Fatal(err)
	}
	r, err := Run(cfg(Faults{Drop: 0.01, Dup: 0.05, ReorderWindow: 16, ReplayFail: 0.2, Retry: 5}), s)
	if err != nil {
		t.Fatal(err)
	}
	charges, retries, err := Finalize(db, r)
	if err != nil {
		t.Fatal(err)
	}
	var raw int64
	db.QueryRow(`SELECT count(*) FROM raw_events`).Scan(&raw)
	if raw != int64(r.Published) {
		t.Fatalf("raw rows %d, published %d", raw, r.Published)
	}
	if retries == 0 || charges+retries != raw {
		t.Fatalf("charges %d + retries %d != raw %d", charges, retries, raw)
	}
	var dup int64
	db.QueryRow(`SELECT count(*) FROM (SELECT sub, period FROM charges GROUP BY 1,2 HAVING count(*) > 1)`).Scan(&dup)
	if dup != 0 {
		t.Fatal("a subscription was billed twice for one month")
	}
	var st string
	db.QueryRow(`SELECT status FROM window_close`).Scan(&st)
	if st != "closed" {
		t.Fatal(st)
	}
}

func TestWindowDeadlineIsThreeHoursAfterUTCDayEnds(t *testing.T) {
	loc := time.FixedZone("PST", -8*3600)
	w := Window{Day: time.Date(2026, 12, 11, 20, 0, 0, 0, loc)} // already Dec 12 in UTC
	if w.Label() != "2026-12-12" || !w.Deadline().Equal(time.Date(2026, 12, 13, 3, 0, 0, 0, time.UTC)) {
		t.Fatalf("%s %s", w.Label(), w.Deadline())
	}
}

// Value receiver: the method gets a copy, so changing it cannot touch the caller's event.
func (e Event) withAmountVR(a int64) Event { e.Amount = a; return e }
func (e *Event) setAmountPR(a int64)       { e.Amount = a }

func TestReceiverSemantics(t *testing.T) {
	e := Event{Amount: 100}
	_ = e.withAmountVR(5)
	if e.Amount != 100 {
		t.Fatal("a value receiver must not change the caller's value")
	}
	e.setAmountPR(5)
	if e.Amount != 5 {
		t.Fatal("a pointer receiver changes the caller's value")
	}
	tr := NewTracker(0)
	cp := *tr
	tr.Observe(Event{Seq: 1})
	if cp.Count() != 0 || tr.Count() != 1 {
		t.Fatal("a copy of a Tracker does not see later updates, which is why Tracker uses pointer receivers")
	}
}

func TestBadConfigIsRefused(t *testing.T) {
	if _, err := Run(Config{Partitions: 0, EventsPerPart: 10}, &CountSink{}); err == nil {
		t.Fatal("zero partitions")
	}
	if _, err := Run(Config{Partitions: 1, EventsPerPart: SubsPerPartition*MaxMonths + 1}, &CountSink{}); err == nil {
		t.Fatal("too many events would repeat a billing month")
	}
}
