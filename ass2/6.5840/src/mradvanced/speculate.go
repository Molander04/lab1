package mradvanced

import "time"

// 2.3 Straggler mitigation

type ProgressArgs struct {
	Type     TaskType
	ID       int
	Fraction float64
}
type ProgressReply struct{}

// reportProgress sends the current task's progress to the coordinator.
func reportProgress(t TaskType, id int, fraction float64) {
}

// ReportProgress stores a worker's progress for a task.
func (c *Coordinator) ReportProgress(args *ProgressArgs, reply *ProgressReply) error {
	return nil
}

// estimateTimeLeft estimates remaining time from progress and start time.
func estimateTimeLeft(fraction float64, started, now time.Time) time.Duration {
	return 0
}

// pickSpeculative returns the task to copy, or ID -1 if none.
func (c *Coordinator) pickSpeculative() (TaskType, int) {
	return MapTask, -1
}
