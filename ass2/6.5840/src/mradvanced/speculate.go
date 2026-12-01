package mradvanced

import (
	"os"
	"sync"
	"time"
)

// 2.3 Straggler mitigation (LATE: copy the task with the longest time left)

const (
	specMinRuntime  = 3 * time.Second // judge a task only after it has run this long
	specMinTimeLeft = 1 * time.Second // don't copy a task that is about to finish
	specMaxCopies   = 2               // max copies running at the same time
	progressEvery   = 1 * time.Second // how often a worker reports progress
)

type ProgressArgs struct {
	Type     TaskType
	ID       int
	Fraction float64
}
type ProgressReply struct{}

// ---------- worker side ----------

var (
	progMu  sync.Mutex
	progVal float64
)

func setProgress(f float64) {
	progMu.Lock()
	progVal = f
	progMu.Unlock()
}

func getProgress() float64 {
	progMu.Lock()
	defer progMu.Unlock()
	return progVal
}

func reportProgress(t TaskType, id int, fraction float64) {
	args := ProgressArgs{Type: t, ID: id, Fraction: fraction}
	reply := ProgressReply{}
	call("Coordinator.ReportProgress", &args, &reply)
}

func startProgress(t TaskType, id int) (stop func()) {
	setProgress(0)
	done := make(chan struct{})
	go func() {
		tick := time.NewTicker(progressEvery)
		defer tick.Stop()
		for {
			select {
			case <-done:
				return
			case <-tick.C:
				reportProgress(t, id, getProgress())
			}
		}
	}()
	return func() { close(done) }
}

func slowIfAsked() {
	if os.Getenv("MR_SLOW") != "" {
		time.Sleep(20 * time.Second)
	}
}

// ---------- coordinator side ----------

func (c *Coordinator) ReportProgress(args *ProgressArgs, reply *ProgressReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	var tasks []task
	switch args.Type {
	case MapTask:
		tasks = c.mapTasks
	case ReduceTask:
		tasks = c.reduceTasks
	default:
		return nil
	}
	if args.ID < 0 || args.ID >= len(tasks) {
		return nil
	}
	if args.Fraction > tasks[args.ID].progress {
		tasks[args.ID].progress = args.Fraction
	}
	return nil
}

func estimateTimeLeft(fraction float64, started, now time.Time) time.Duration {
	elapsed := now.Sub(started)
	if fraction <= 0 || elapsed <= 0 {
		return time.Duration(1 << 62) // no progress yet: treat as very slow
	}
	if fraction >= 1 {
		return 0
	}
	rate := fraction / elapsed.Seconds()
	return time.Duration((1 - fraction) / rate * float64(time.Second))
}

func pickSpeculative(tasks []task, now time.Time) int {
	if os.Getenv("MR_NOSPEC") != "" {
		return -1
	}

	copies := 0
	for i := range tasks {
		if tasks[i].state == inProgress && tasks[i].copied {
			copies++
		}
	}
	if copies >= specMaxCopies {
		return -1
	}

	best, bestLeft := -1, time.Duration(0)
	for i := range tasks {
		t := &tasks[i]
		if t.state != inProgress || t.copied || now.Sub(t.started) < specMinRuntime {
			continue
		}
		left := estimateTimeLeft(t.progress, t.started, now)
		if left >= specMinTimeLeft && left > bestLeft {
			best, bestLeft = i, left
		}
	}
	if best >= 0 {
		tasks[best].copied = true
	}
	return best
}
