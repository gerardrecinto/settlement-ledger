package closeflow

import (
	"errors"
	"testing"
	"time"

	"go.temporal.io/sdk/testsuite"
)

var day = time.Date(2026, 12, 11, 0, 0, 0, 0, time.UTC)

func in(n int) CloseInput {
	return CloseInput{Window: "2026-12-11", Partitions: n, Deadline: day.Add(29 * time.Hour)}
}

// fake stands in for the worker's activities and records what the workflow asked for.
type fake struct {
	replayErr  error
	charges    int64
	exceptions []int
	replays    []int
	seen       map[string]int
}

func (f *fake) Replay(window string, partition int) error {
	f.replays = append(f.replays, partition)
	return f.replayErr
}
func (f *fake) BuildRevenue(window string, exceptions []int) (CloseSummary, error) {
	f.exceptions = exceptions
	return CloseSummary{Charges: f.charges}, nil
}
func (f *fake) Charge(sub, period uint32, key string) error { f.seen[key]++; return nil }

func TestClosesEarlyWhenEveryPartitionIsProven(t *testing.T) {
	var s testsuite.WorkflowTestSuite
	env := s.NewTestWorkflowEnvironment()
	f := &fake{charges: 99}
	env.RegisterActivity(f)
	for p := 0; p < 3; p++ {
		p := p
		env.RegisterDelayedCallback(func() { env.SignalWorkflow(SignalPartition, PartitionVerified{Partition: p, Complete: true}) }, time.Duration(p+1)*time.Minute)
	}
	env.SetStartTime(day.Add(24 * time.Hour))
	env.ExecuteWorkflow(DailyClose, in(3))
	var r CloseResult
	if err := env.GetWorkflowResult(&r); err != nil {
		t.Fatal(err)
	}
	if r.Status != "closed" || r.Complete != 3 || r.Charges != 99 || len(f.replays) != 0 {
		t.Fatalf("%+v replays %v", r, f.replays)
	}
	if env.Now().After(day.Add(24*time.Hour + time.Hour)) {
		t.Fatalf("should close as soon as the last proof arrives, closed at %s", env.Now())
	}
}

func TestDeadlineClosesWithExceptionsInsteadOfWaiting(t *testing.T) {
	var s testsuite.WorkflowTestSuite
	env := s.NewTestWorkflowEnvironment()
	f := &fake{charges: 50, replayErr: errors.New("source unavailable")}
	env.RegisterActivity(f)
	env.RegisterDelayedCallback(func() { env.SignalWorkflow(SignalPartition, PartitionVerified{Partition: 0, Complete: true}) }, time.Hour)
	env.SetStartTime(day.Add(24 * time.Hour))
	env.ExecuteWorkflow(DailyClose, in(2))
	var r CloseResult
	if err := env.GetWorkflowResult(&r); err != nil {
		t.Fatal(err)
	}
	if r.Status != "closed_with_exceptions" || len(r.Exceptions) != 1 || r.Exceptions[0] != 1 || r.Charges != 50 {
		t.Fatalf("%+v", r)
	}
	if len(f.exceptions) != 1 || f.exceptions[0] != 1 {
		t.Fatalf("revenue was built without being told about the open partition: %v", f.exceptions)
	}
	if env.Now().Before(in(2).Deadline) {
		t.Fatalf("closed at %s, before the deadline %s, while a partition was still open", env.Now(), in(2).Deadline)
	}
}

func TestBadInputIsNotRetried(t *testing.T) {
	var s testsuite.WorkflowTestSuite
	env := s.NewTestWorkflowEnvironment()
	env.ExecuteWorkflow(DailyClose, in(0))
	if env.GetWorkflowError() == nil {
		t.Fatal("zero partitions must fail")
	}
}

func TestSubscriptionChargesEveryMonthOnceWithAStableKey(t *testing.T) {
	var s testsuite.WorkflowTestSuite
	env := s.NewTestWorkflowEnvironment()
	rec := &fake{seen: map[string]int{}}
	env.RegisterActivity(rec)
	env.ExecuteWorkflow(SubscriptionBilling, BillingInput{Sub: 7, StartYear: 2026, StartMonth: 11, Months: 6})
	if err := env.GetWorkflowError(); err != nil {
		t.Fatal(err)
	}
	want := []string{"7-202611", "7-202612", "7-202701", "7-202702", "7-202703", "7-202704"}
	for _, k := range want {
		if rec.seen[k] != 1 {
			t.Fatalf("%s charged %d times, all: %v", k, rec.seen[k], rec.seen)
		}
	}
	if len(rec.seen) != 6 {
		t.Fatal(rec.seen)
	}
}

func TestLongSubscriptionContinuesAsNew(t *testing.T) {
	var s testsuite.WorkflowTestSuite
	env := s.NewTestWorkflowEnvironment()
	rec := &fake{seen: map[string]int{}}
	env.RegisterActivity(rec)
	env.ExecuteWorkflow(SubscriptionBilling, BillingInput{Sub: 1, StartYear: 2026, StartMonth: 1, Months: 30})
	err := env.GetWorkflowError()
	if err == nil || len(rec.seen) != 12 {
		t.Fatalf("expected continue-as-new after 12 charges, got %d charges and %v", len(rec.seen), err)
	}
}
