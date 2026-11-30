package mradvanced

import (
	"6.5840/mr"
)

// Worker owns its intermediate files and exposes them through Worker.Fetch.
// Address must be reachable from other workers, not localhost.
type Worker struct {
	ID, Address, Coordinator, WorkDir string
	Mapf                              func(string, string) []mr.KeyValue
	Reducef                           func(string, []string) string
}

func (w *Worker) Fetch(_ *FetchArgs, _ *FetchReply) error { return ErrNotImplemented }

// Run is the implementation entry point. Keep serving Fetch while executing
// tasks and retry coordinator RPCs after failures; an RPC failure is not Exit.
func (w *Worker) Run() error { return ErrNotImplemented }

// TODO: add deadline-bounded TCP RPC calls and retry with backoff, periodic
// progress reporting, attempt-scoped local files, and atomic output writes.
// TODO: use the existing mr.KeyValue/plugin interface; adapt the basic worker's
// map partitioning and reduce grouping to return errors and use local paths.
