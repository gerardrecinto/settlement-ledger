// Package closeflow holds the two Temporal workflows around the event stream: the daily close,
// which waits for every partition to be proven complete or for the deadline, and the
// subscription billing loop, which charges one customer month after month.
package closeflow

import (
	"fmt"
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

const SignalPartition = "partition-verified"

type CloseInput struct {
	Window     string
	Partitions int
	Deadline   time.Time // 03:00 UTC the day after the window
}

// PartitionVerified is sent by each partition worker when its proof finishes.
type PartitionVerified struct {
	Partition int
	Complete  bool
}

type CloseResult struct {
	Status     string // closed or closed_with_exceptions
	Complete   int
	Exceptions []int // partitions still unproven at the deadline
	Charges    int64
}

type CloseSummary struct{ Charges int64 }

// Activities are implemented by the worker and referenced by name in the workflows, so tests can mock them.
type Activities struct{}

func (a *Activities) Replay(window string, partition int) error { return nil }
func (a *Activities) BuildRevenue(window string, exceptions []int) (CloseSummary, error) {
	return CloseSummary{}, nil
}
func (a *Activities) Charge(sub uint32, period uint32, key string) error { return nil }

// DailyClose waits until every partition reports a complete proof or the deadline passes. At the
// deadline it asks for one last replay of each missing partition, then builds revenue from what
// is proven and lists the rest as exceptions, so revenue is produced on time either way.
func DailyClose(ctx workflow.Context, in CloseInput) (CloseResult, error) {
	if in.Partitions < 1 {
		return CloseResult{}, temporal.NewNonRetryableApplicationError("partitions must be at least 1", "BadInput", nil)
	}
	done := map[int]bool{}
	var res CloseResult
	workflow.SetQueryHandler(ctx, "progress", func() (string, error) {
		return fmt.Sprintf("%d of %d partitions proven", len(done), in.Partitions), nil
	})
	sig := workflow.GetSignalChannel(ctx, SignalPartition)
	wait := in.Deadline.Sub(workflow.Now(ctx))
	timerCtx, cancel := workflow.WithCancel(ctx)
	timer := workflow.NewTimer(timerCtx, wait)
	expired := false
	for len(done) < in.Partitions && !expired {
		sel := workflow.NewSelector(ctx)
		sel.AddReceive(sig, func(c workflow.ReceiveChannel, _ bool) {
			var m PartitionVerified
			c.Receive(ctx, &m)
			if m.Complete {
				done[m.Partition] = true
			}
		})
		sel.AddFuture(timer, func(workflow.Future) { expired = true })
		sel.Select(ctx)
	}
	cancel()

	ao := workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Minute,
		RetryPolicy:         &temporal.RetryPolicy{MaximumAttempts: 3},
	}
	actx := workflow.WithActivityOptions(ctx, ao)
	for p := 0; p < in.Partitions; p++ {
		if !done[p] {
			// One last try. A failure here is not fatal: the partition is listed as an exception.
			// Replay only requests the events; proof still has to arrive by signal, so the
			// partition stays listed as an exception either way.
			_ = workflow.ExecuteActivity(actx, "Replay", in.Window, p).Get(ctx, nil)
			res.Exceptions = append(res.Exceptions, p)
		}
	}
	var sum CloseSummary
	if err := workflow.ExecuteActivity(actx, "BuildRevenue", in.Window, res.Exceptions).Get(ctx, &sum); err != nil {
		return res, err
	}
	res.Complete = len(done)
	res.Charges = sum.Charges
	res.Status = "closed"
	if len(res.Exceptions) > 0 {
		res.Status = "closed_with_exceptions"
	}
	return res, nil
}

type BillingInput struct {
	Sub        uint32
	StartYear  int
	StartMonth int
	Months     int // months left to bill
}

// SubscriptionBilling charges one subscription once a month. The activity gets a key made from
// the subscription and the month, so Temporal retrying it, or a worker crash in the middle,
// cannot bill the same month twice downstream. After 12 months it continues as new so the
// history stays small however long the subscription lives.
func SubscriptionBilling(ctx workflow.Context, in BillingInput) error {
	ao := workflow.ActivityOptions{
		StartToCloseTimeout: time.Minute,
		RetryPolicy:         &temporal.RetryPolicy{InitialInterval: time.Second, BackoffCoefficient: 2, MaximumAttempts: 5},
	}
	actx := workflow.WithActivityOptions(ctx, ao)
	y, m := in.StartYear, in.StartMonth
	for i := 0; in.Months > 0; i++ {
		if i == 12 {
			next := in
			next.StartYear, next.StartMonth = y, m
			return workflow.NewContinueAsNewError(ctx, SubscriptionBilling, next)
		}
		period := uint32(y*100 + m)
		key := fmt.Sprintf("%d-%d", in.Sub, period)
		if err := workflow.ExecuteActivity(actx, "Charge", in.Sub, period, key).Get(ctx, nil); err != nil {
			return err
		}
		in.Months--
		m++
		if m > 12 {
			m, y = 1, y+1
		}
		if in.Months > 0 {
			next := time.Date(y, time.Month(m), 1, 0, 0, 0, 0, time.UTC)
			if err := workflow.Sleep(ctx, next.Sub(workflow.Now(ctx))); err != nil {
				return err
			}
		}
	}
	return nil
}
