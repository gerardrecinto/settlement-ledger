package stream

import "sort"

// Range is an inclusive span of missing sequence numbers.
type Range struct{ From, To uint64 }

type Outcome int

const (
	Accepted Outcome = iota
	Duplicate
)

// Tracker records what one partition has delivered. It keeps a contiguous high-water mark and a
// small set of sequence numbers that arrived early, so memory follows the reorder window and the
// gaps, not the number of events. One goroutine owns a Tracker, so it needs no lock.
type Tracker struct {
	part    uint16
	hwm     uint64
	pending map[uint64]struct{}
	count   uint64
	dups    uint64
	fpSum   uint64
	amount  int64
}

func NewTracker(part uint16) *Tracker {
	return &Tracker{part: part, pending: map[uint64]struct{}{}}
}

// Observe takes one delivered event. A sequence number seen before is a duplicate and changes
// nothing, which is what makes at-least-once delivery safe.
func (t *Tracker) Observe(e Event) Outcome {
	if e.Seq <= t.hwm {
		t.dups++
		return Duplicate
	}
	if _, ok := t.pending[e.Seq]; ok {
		t.dups++
		return Duplicate
	}
	t.count++
	t.fpSum += e.Fingerprint()
	t.amount += e.Amount
	if e.Seq == t.hwm+1 {
		t.hwm++
		for {
			if _, ok := t.pending[t.hwm+1]; !ok {
				break
			}
			delete(t.pending, t.hwm+1)
			t.hwm++
		}
	} else {
		t.pending[e.Seq] = struct{}{}
	}
	return Accepted
}

func (t *Tracker) Count() uint64      { return t.count }
func (t *Tracker) Duplicates() uint64 { return t.dups }

// Missing lists the sequence numbers up to last that have not arrived.
func (t *Tracker) Missing(last uint64) []Range {
	keys := make([]uint64, 0, len(t.pending))
	for k := range t.pending {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	var out []Range
	next := t.hwm + 1
	for _, k := range keys {
		if k > last {
			break
		}
		if k > next {
			out = append(out, Range{next, k - 1})
		}
		next = k + 1
	}
	if next <= last {
		out = append(out, Range{next, last})
	}
	return out
}

// Verdict says whether a partition's window is provably complete.
type Verdict struct {
	Complete   bool    `json:"complete"`
	Expected   uint64  `json:"expected"`
	Received   uint64  `json:"received"`
	Missing    []Range `json:"missing,omitempty"`
	ContentOK  bool    `json:"content_ok"`
	Duplicates uint64  `json:"duplicates"`
}

// Verify checks received events against the sender's manifest. Complete needs all three:
// no missing sequence numbers, the same count, and the same sum of fingerprints and amounts.
// If the sequence is whole but the sums differ, an event changed in flight.
func (t *Tracker) Verify(m Manifest) Verdict {
	miss := t.Missing(m.LastSeq)
	v := Verdict{Expected: m.Count, Received: t.count, Missing: miss, Duplicates: t.dups}
	v.ContentOK = t.fpSum == m.FpSum && t.amount == m.AmountSum
	v.Complete = len(miss) == 0 && t.count == m.Count && v.ContentOK
	return v
}
