package mradvanced

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"time"
)

const stateFile = "coordinator-state.json"

type savedTask struct {
	State    taskState
	Started  time.Time
	Attempts []attempt
	Winner   uint64
	Progress float64
	Copied   bool
}
type coordinatorState struct {
	Version               int
	Files                 []string
	NReduce               int
	MapTasks, ReduceTasks []savedTask
	NextAttempt           uint64
}

// saveState is called with c.mu held. A successful return means the snapshot
// and its directory entry have been flushed before the RPC is acknowledged.
func (c *Coordinator) saveState() error {
	state := coordinatorState{Version: 1, Files: c.files, NReduce: c.nReduce, NextAttempt: c.nextAttempt}
	for _, t := range c.mapTasks {
		state.MapTasks = append(state.MapTasks, savedTask{t.state, t.started, t.attempts, t.winner, t.progress, t.copied})
	}
	for _, t := range c.reduceTasks {
		state.ReduceTasks = append(state.ReduceTasks, savedTask{t.state, t.started, t.attempts, t.winner, t.progress, t.copied})
	}
	data, err := json.Marshal(state)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(".", ".coordinator-state-*")
	if err != nil {
		return err
	}
	name := f.Name()
	defer os.Remove(name)
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = os.Rename(name, stateFile); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(stateFile))
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

func (c *Coordinator) loadState() (bool, error) {
	data, err := os.ReadFile(stateFile)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var s coordinatorState
	if err = json.Unmarshal(data, &s); err != nil {
		return false, err
	}
	if s.Version != 1 || !reflect.DeepEqual(s.Files, c.files) || s.NReduce != c.nReduce || len(s.MapTasks) != len(c.mapTasks) || len(s.ReduceTasks) != len(c.reduceTasks) {
		return false, fmt.Errorf("saved coordinator state does not match this job")
	}
	restore := func(dst []task, src []savedTask) (int, error) {
		done := 0
		for i, t := range src {
			if t.State < idle || t.State > completed {
				return 0, fmt.Errorf("invalid task state")
			}
			dst[i] = task{state: t.State, started: t.Started, attempts: t.Attempts, winner: t.Winner, progress: t.Progress, copied: t.Copied}
			if t.State == completed {
				done++
			}
		}
		return done, nil
	}
	if c.mapsDone, err = restore(c.mapTasks, s.MapTasks); err != nil {
		return false, err
	}
	if c.reducesDone, err = restore(c.reduceTasks, s.ReduceTasks); err != nil {
		return false, err
	}
	c.nextAttempt = s.NextAttempt
	return true, nil
}

// callWithRetry bounds an individual outage; callers retain the same request
// and retry again until a coordinator explicitly responds.
func callWithRetry(rpcname string, args interface{}, reply interface{}) bool {
	deadline := time.Now().Add(3 * time.Second)
	for {
		if call(rpcname, args, reply) {
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(250 * time.Millisecond)
	}
}
