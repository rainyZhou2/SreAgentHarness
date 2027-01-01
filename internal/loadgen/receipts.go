package loadgen

import (
	"container/heap"
	"context"
	"time"
)

type receiptQueue struct {
	groups chan []Sample
	slots  chan struct{}
}

func (q receiptQueue) submit(group []Sample) bool {
	select {
	case q.slots <- struct{}{}:
		q.groups <- group
		return true
	default:
		return false
	}
}

type receiptCheck struct {
	pending       []*Sample
	due, deadline time.Time
	backoff       time.Duration
}

type receiptSchedule []*receiptCheck

func (s receiptSchedule) Len() int           { return len(s) }
func (s receiptSchedule) Less(i, j int) bool { return s[i].due.Before(s[j].due) }
func (s receiptSchedule) Swap(i, j int)      { s[i], s[j] = s[j], s[i] }
func (s *receiptSchedule) Push(x any)        { *s = append(*s, x.(*receiptCheck)) }
func (s *receiptSchedule) Pop() any {
	i := len(*s) - 1
	v := (*s)[i]
	(*s)[i] = nil
	*s = (*s)[:i]
	return v
}

func (c *client) newCheck(group []Sample) *receiptCheck {
	check := &receiptCheck{pending: make([]*Sample, len(group)), deadline: group[0].Sent.Add(c.Timeout), backoff: 50 * time.Millisecond, due: *group[0].Admitted}
	for i := range group {
		check.pending[i] = &group[i]
	}
	if c.Async {
		check.due = check.due.Add(min(check.backoff, c.Timeout/10))
	}
	if check.due.After(check.deadline) {
		check.due = check.deadline
	}
	return check
}

// A slot covers the entire receipt lifetime, including time in the retry heap.
func (c *client) verifyReceipts(ctx context.Context, q receiptQueue, results chan<- Sample) {
	in := q.groups
	var waiting receiptSchedule
	timer := time.NewTimer(0)
	defer timer.Stop()
	for in != nil || len(waiting) > 0 {
		var alarm <-chan time.Time
		var cancelled <-chan struct{}
		if len(waiting) > 0 {
			wait := time.Until(waiting[0].due)
			if wait <= 0 || ctx.Err() != nil {
				check := heap.Pop(&waiting).(*receiptCheck)
				c.pollReceipts(ctx, check, results)
				if len(check.pending) > 0 {
					heap.Push(&waiting, check)
				} else {
					<-q.slots
				}
				continue
			}
			timer.Reset(wait)
			alarm = timer.C
			cancelled = ctx.Done()
		}
		select {
		case group, ok := <-in:
			if !ok {
				in = nil
			} else {
				heap.Push(&waiting, c.newCheck(group))
			}
		case <-alarm:
		case <-cancelled:
		}
	}
}

func (c *client) pollReceipts(ctx context.Context, check *receiptCheck, results chan<- Sample) {
	op, stop := context.WithDeadline(ctx, check.deadline)
	defer stop()
	var items []receipt
	failure := "timeout_or_cancelled"
	if op.Err() == nil {
		items, failure = c.lookup(op, check.pending)
	}
	next := check.pending[:0]
	for i, s := range check.pending {
		result := failure
		if result == "" {
			result = c.checkReceipt(s, items[i])
			if result == "pending" {
				next = append(next, s)
				continue
			}
		}
		s.Failure = result
		finish(op, s)
		results <- *s
	}
	check.pending = next
	check.due = time.Now().Add(check.backoff)
	if check.due.After(check.deadline) {
		check.due = check.deadline
	}
	check.backoff = min(check.backoff*2, time.Second)
}
