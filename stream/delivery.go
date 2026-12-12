package stream

// Faults describes how a delivery path misbehaves. It stands in for Kafka consumers seeing
// at-least-once delivery, rebalances and in-flight damage. It is a simulation, not a broker.
type Faults struct {
	Drop          float64 // chance an event never arrives on first delivery
	Dup           float64 // chance an event arrives twice
	Corrupt       float64 // chance an event arrives with a changed amount
	ReorderWindow int     // events shuffled within blocks of this size
	ReplayFail    float64 // chance a replay request for a range gets nothing back
	Retry         int     // per mille of charges the producer sends again under a new seq
}

type rng struct{ s uint64 }

func (r *rng) next() uint64 { r.s += 0x9E3779B97F4A7C15; return mix(r.s) }
func (r *rng) f() float64   { return float64(r.next()>>11) / (1 << 53) }

func manifestFor(w Window, p uint16, n uint64, retry int) Manifest {
	m := Manifest{Window: w.Label(), Partition: p, Count: n, LastSeq: n}
	for s := uint64(1); s <= n; s++ {
		e := EventAt(p, s, retry)
		m.FpSum += e.Fingerprint()
		m.AmountSum += e.Amount
	}
	return m
}

// deliver sends events 1..n for one partition through the fault model and closes out.
func deliver(p uint16, n uint64, f Faults, seed uint64, out chan<- Event) {
	defer close(out)
	r := &rng{s: seed ^ uint64(p)<<32}
	win := f.ReorderWindow
	if win < 1 {
		win = 1
	}
	block := make([]Event, 0, win)
	flush := func() {
		for i := len(block) - 1; i > 0; i-- {
			j := int(r.next() % uint64(i+1))
			block[i], block[j] = block[j], block[i]
		}
		for _, e := range block {
			out <- e
		}
		block = block[:0]
	}
	for s := uint64(1); s <= n; s++ {
		e := EventAt(p, s, f.Retry)
		if r.f() < f.Drop {
			continue
		}
		if r.f() < f.Corrupt {
			e.Amount += 1
		}
		block = append(block, e)
		if r.f() < f.Dup {
			block = append(block, e)
		}
		if len(block) >= win {
			flush()
		}
	}
	flush()
}

// replay answers a request to re-read a range from the retained log.
func replay(p uint16, rg Range, f Faults, r *rng) ([]Event, bool) {
	if r.f() < f.ReplayFail {
		return nil, false
	}
	out := make([]Event, 0, rg.To-rg.From+1)
	for s := rg.From; s <= rg.To; s++ {
		out = append(out, EventAt(p, s, f.Retry))
	}
	return out, true
}
