package stream

import (
	"fmt"
	"sync"
	"time"
)

// Config sets up one window of ingest.
type Config struct {
	Window        Window
	Partitions    int
	EventsPerPart uint64
	Faults        Faults
	MaxReplays    int // replay attempts per partition before closing with exceptions
	Batch         int
	Seed          uint64
}

// PartResult is the outcome for one partition.
type PartResult struct {
	Partition    int      `json:"partition"`
	Manifest     Manifest `json:"-"`
	Expected     uint64   `json:"expected"`
	Received     uint64   `json:"received"`
	Duplicates   uint64   `json:"duplicates"`
	MissingFirst uint64   `json:"missing_first_pass"`
	Replayed     uint64   `json:"replayed"`
	MissingFinal []Range  `json:"missing_final,omitempty"`
	ContentOK    bool     `json:"content_ok"`
	Status       string   `json:"status"` // complete, healed, exception
}

// Report is the proof for a whole window.
type Report struct {
	Window       string       `json:"window"`
	Deadline     string       `json:"deadline"`
	Partitions   []PartResult `json:"partitions"`
	Published    uint64       `json:"published"`
	Delivered    uint64       `json:"delivered"`
	UniqueStored uint64       `json:"unique_received"`
	Duplicates   uint64       `json:"duplicates_dropped"`
	Replayed     uint64       `json:"replayed"`
	Exceptions   int          `json:"exceptions"`
	Closed       string       `json:"status"` // closed, closed_with_exceptions
	Seconds      float64      `json:"seconds"`
	EventsPerSec float64      `json:"events_per_sec"`
}

// Sink takes accepted events. SQLSink writes them to the OLTP database; CountSink only counts.
type Sink interface {
	Write(batch []Event) error
}

// Run ingests one window. Each partition gets a delivery goroutine and a worker goroutine that
// owns its Tracker; workers hand batches to one writer goroutine over a channel, the same shape
// as many consumers in front of one database writer.
func Run(cfg Config, sink Sink) (*Report, error) {
	if cfg.Partitions < 1 || cfg.Partitions > 1<<16 {
		return nil, fmt.Errorf("partitions must be between 1 and 65536")
	}
	if cfg.EventsPerPart < 1 || cfg.EventsPerPart > SubsPerPartition*MaxMonths {
		return nil, fmt.Errorf("events per partition must be between 1 and %d", SubsPerPartition*MaxMonths)
	}
	if cfg.Batch < 1 {
		cfg.Batch = 5000
	}
	start := time.Now()
	batches := make(chan []Event, cfg.Partitions)
	var werr error
	var wwg sync.WaitGroup
	wwg.Add(1)
	go func() {
		defer wwg.Done()
		for b := range batches {
			if werr == nil {
				werr = sink.Write(b)
			}
		}
	}()

	results := make(chan PartResult, cfg.Partitions)
	var wg sync.WaitGroup
	for p := 0; p < cfg.Partitions; p++ {
		wg.Add(1)
		go func(p uint16) {
			defer wg.Done()
			results <- runPartition(cfg, p, batches)
		}(uint16(p))
	}
	wg.Wait()
	close(results)
	close(batches)
	wwg.Wait()
	if werr != nil {
		return nil, werr
	}

	rep := &Report{Window: cfg.Window.Label(), Deadline: cfg.Window.Deadline().Format(time.RFC3339)}
	rep.Partitions = make([]PartResult, cfg.Partitions)
	for r := range results {
		rep.Partitions[r.Partition] = r
	}
	for _, r := range rep.Partitions {
		rep.Published += r.Expected
		rep.UniqueStored += r.Received
		rep.Duplicates += r.Duplicates
		rep.Delivered += r.Received + r.Duplicates
		rep.Replayed += r.Replayed
		if r.Status == "exception" {
			rep.Exceptions++
		}
	}
	rep.Closed = "closed"
	if rep.Exceptions > 0 {
		rep.Closed = "closed_with_exceptions"
	}
	rep.Seconds = time.Since(start).Seconds()
	rep.EventsPerSec = float64(rep.Delivered) / rep.Seconds
	return rep, nil
}

func runPartition(cfg Config, p uint16, batches chan<- []Event) PartResult {
	tr := NewTracker(p)
	in := make(chan Event, 2048)
	go deliver(p, cfg.EventsPerPart, cfg.Faults, cfg.Seed, in)
	batch := make([]Event, 0, cfg.Batch)
	send := func() {
		if len(batch) > 0 {
			batches <- batch
			batch = make([]Event, 0, cfg.Batch)
		}
	}
	take := func(e Event) {
		if tr.Observe(e) == Accepted {
			batch = append(batch, e)
			if len(batch) >= cfg.Batch {
				send()
			}
		}
	}
	for e := range in {
		take(e)
	}
	send()

	m := manifestFor(cfg.Window, p, cfg.EventsPerPart, cfg.Faults.Retry)
	v := tr.Verify(m)
	res := PartResult{Partition: int(p), Manifest: m, Expected: m.Count}
	for _, g := range v.Missing {
		res.MissingFirst += g.To - g.From + 1
	}
	rr := &rng{s: cfg.Seed ^ 0x5eed ^ uint64(p)}
	for a := 0; a < cfg.MaxReplays && len(v.Missing) > 0; a++ {
		for _, g := range v.Missing {
			if evs, ok := replay(p, g, cfg.Faults, rr); ok {
				for _, e := range evs {
					take(e)
				}
				res.Replayed += uint64(len(evs))
			}
		}
		send()
		v = tr.Verify(m)
	}
	send()
	res.Received, res.Duplicates, res.MissingFinal, res.ContentOK = v.Received, v.Duplicates, v.Missing, v.ContentOK
	switch {
	case v.Complete && res.MissingFirst == 0:
		res.Status = "complete"
	case v.Complete:
		res.Status = "healed"
	default:
		res.Status = "exception"
	}
	return res
}

// CountSink is the no-database sink used for volume runs and tests.
type CountSink struct {
	mu sync.Mutex
	N  uint64
}

func (c *CountSink) Write(b []Event) error {
	c.mu.Lock()
	c.N += uint64(len(b))
	c.mu.Unlock()
	return nil
}
