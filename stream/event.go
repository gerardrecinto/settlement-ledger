// Package stream ingests partitioned charge events and proves that every one of them arrived.
//
// Receivers follow one rule. Event, ChargeKey and Manifest are small immutable values, so their
// methods use value receivers: calling them can never change the caller's copy. Tracker and
// Report accumulate state, so their methods use pointer receivers: every call updates the one
// shared value.
package stream

import (
	"fmt"
	"time"
)

// Event is one subscription charge on one partition. Seq starts at 1 and has no gaps at the source.
type Event struct {
	Partition uint16
	Seq       uint64
	Sub       uint32
	Period    uint32 // billing month as YYYYMM
	Amount    int64  // minor units
}

// ChargeKey is the business identity of a charge: one per subscription per billing month.
type ChargeKey struct {
	Sub    uint32
	Period uint32
}

func (e Event) ChargeKey() ChargeKey { return ChargeKey{e.Sub, e.Period} }

func mix(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	x ^= x >> 31
	return x
}

// Fingerprint hashes every field. The sum of fingerprints is order independent, so a receiver
// can compare it with the sender's sum without caring how events were reordered. tools/audit.py
// recomputes the same function.
func (e Event) Fingerprint() uint64 {
	h := mix(uint64(e.Partition)<<48 ^ e.Seq)
	h = mix(h ^ (uint64(e.Sub)<<32 | uint64(e.Period)))
	return mix(h ^ uint64(e.Amount))
}

// Manifest is the sender's control record for one partition and one UTC day: how many events it
// published, the last sequence number, and the order-independent sums.
type Manifest struct {
	Window    string
	Partition uint16
	Count     uint64
	LastSeq   uint64
	FpSum     uint64
	AmountSum int64
}

// Window is one UTC day and the time by which its revenue must be produced.
type Window struct{ Day time.Time }

const closeAfterUTC = 3 * time.Hour

func (w Window) Label() string { return w.Day.UTC().Format("2006-01-02") }
func (w Window) Deadline() time.Time {
	return w.Day.UTC().Truncate(24 * time.Hour).Add(24*time.Hour + closeAfterUTC)
}

// Content is the deterministic charge for sequence n on a partition. Each partition bills
// SubsPerPartition subscriptions once per month, month after month, so one (sub, period) pair
// appears once unless the producer retries.
const (
	SubsPerPartition = 50_000
	MaxMonths        = 36
)

func content(p uint16, n uint64) (sub, period uint32, amount int64) {
	idx := n - 1
	sub = uint32(p)*SubsPerPartition + uint32(idx%SubsPerPartition)
	k := uint32((idx / SubsPerPartition) % MaxMonths)
	period = (2026+k/12)*100 + k%12 + 1
	amount = 499 + int64(sub%5)*500
	return
}

// EventAt rebuilds an event from the retained log. A retry makes sequence n carry the same charge
// as n-1, the way a producer that timed out and resent would.
func EventAt(p uint16, n uint64, retryPerMille int) Event {
	src := n
	if n > 1 && int(mix(uint64(p)<<48^n^0xabc)%1000) < retryPerMille {
		src = n - 1
	}
	s, per, a := content(p, src)
	return Event{Partition: p, Seq: n, Sub: s, Period: per, Amount: a}
}

func (m Manifest) String() string {
	return fmt.Sprintf("%s p%d: %d events, last seq %d", m.Window, m.Partition, m.Count, m.LastSeq)
}
