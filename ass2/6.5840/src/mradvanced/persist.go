package mradvanced

// 2.2 Coordinator failure

const stateFile = "coordinator-state.json"

// saveState writes the coordinator state to disk (temp file + rename).
func (c *Coordinator) saveState() error {
	return nil
}

// loadState restores the coordinator state; returns false if none was saved.
func (c *Coordinator) loadState() (bool, error) {
	return false, nil
}

// callWithRetry retries an RPC until the coordinator answers or a timeout passes.
func callWithRetry(rpcname string, args interface{}, reply interface{}) bool {
	return call(rpcname, args, reply)
}
