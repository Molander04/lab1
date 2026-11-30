package mradvanced

import (
	"errors"
	"net"
	"net/rpc"
)

// ErrNotImplemented makes incomplete behavior visible to RPC clients.
var ErrNotImplemented = errors.New("advanced MapReduce scaffold: not implemented")

// Coordinator is intentionally a stub. Add synchronized durable job state here.
type Coordinator struct {
	StateDir, OutputDir string
	Inputs              []string
	NReduce             int
}

// RequestTask must persist each attempt before returning it. Return Exit only
// after all outputs are durably committed, never for a communication failure.
func (c *Coordinator) RequestTask(_ *RequestTaskArgs, _ *TaskReply) error { return ErrNotImplemented }

// ReportProgress updates liveness and the scheduler's per-attempt estimates.
func (c *Coordinator) ReportProgress(_ *ProgressArgs, _ *Empty) error { return ErrNotImplemented }

// ReportTask must handle retries idempotently and accept valid old-coordinator
// attempts after restart; reject stale generations and losing attempts.
func (c *Coordinator) ReportTask(_ *ReportArgs, _ *ReportReply) error { return ErrNotImplemented }

// ReportFetchFailure should verify worker loss before invalidating map output.
func (c *Coordinator) ReportFetchFailure(_ *FetchFailureArgs, _ *Empty) error {
	return ErrNotImplemented
}

// Serve exposes a dedicated RPC server over TCP, without global RPC state.
func Serve(address, name string, service interface{}) error {
	server := rpc.NewServer()
	if err := server.RegisterName(name, service); err != nil {
		return err
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	defer listener.Close()
	for {
		conn, err := listener.Accept()
		if err != nil {
			return err
		}
		go server.ServeConn(conn)
	}
}
