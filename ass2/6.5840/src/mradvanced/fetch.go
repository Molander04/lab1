package mradvanced

// 2.1 Distribution and worker failures

type FetchArgs struct {
	MapID    int
	ReduceID int
}
type FetchReply struct {
	KVs []KeyValue
}

type OutputArgs struct {
	ReduceID int
	Data     []byte
}
type OutputReply struct{}

type LostMapArgs struct {
	MapID int
}
type LostMapReply struct{}

// FileServer serves this worker's map output to reducers.
type FileServer struct{}

// Fetch returns this worker's map output for one reduce partition.
func (s *FileServer) Fetch(args *FetchArgs, reply *FetchReply) error {
	return nil
}

// fetchPartition gets one partition from the worker at addr.
func fetchPartition(addr string, mapID, reduceID int) ([]KeyValue, error) {
	return nil, nil
}

// SubmitOutput saves a reduce result as mr-out-X on the coordinator.
func (c *Coordinator) SubmitOutput(args *OutputArgs, reply *OutputReply) error {
	return nil
}

// ReportLostMap marks a map task for re-execution when its output is lost.
func (c *Coordinator) ReportLostMap(args *LostMapArgs, reply *LostMapReply) error {
	return nil
}
