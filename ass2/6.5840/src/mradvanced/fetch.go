package mradvanced

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/rpc"
	"os"
	"path/filepath"
	"time"
)

type FetchArgs struct {
	MapID     int
	AttemptID uint64
	ReduceID  int
}
type FetchReply struct {
	KVs []KeyValue
}

type OutputArgs struct {
	ReduceID  int
	AttemptID uint64
	WorkerID  string
	Data      []byte
}
type OutputReply struct {
	Accepted bool
}

type LostMapArgs struct {
	MapID     int
	AttemptID uint64
}
type LostMapReply struct {
	Invalidated bool
}

// FileServer serves this worker's map output to reducers.
type FileServer struct {
	WorkDir string
}

// Fetch returns this worker's map output for one reduce partition.
func (s *FileServer) Fetch(args *FetchArgs, reply *FetchReply) error {
	f, err := os.Open(intermediateName(s.WorkDir, args.MapID, args.AttemptID, args.ReduceID))
	if err != nil {
		return err
	}
	defer f.Close()

	dec := json.NewDecoder(f)
	for {
		var kv KeyValue
		if err := dec.Decode(&kv); err == io.EOF {
			return nil
		} else if err != nil {
			return fmt.Errorf("decode map %d partition %d: %w", args.MapID, args.ReduceID, err)
		}
		reply.KVs = append(reply.KVs, kv)
	}
}

// fetchPartition gets one partition from the worker at addr.
func fetchPartition(addr string, mapID int, attemptID uint64, reduceID int) ([]KeyValue, error) {
	var lastErr error
	for i := 0; i < 3; i++ {
		conn, err := net.DialTimeout("tcp", addr, time.Second)
		if err == nil {
			_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
			client := rpc.NewClient(conn)
			var reply FetchReply
			err = client.Call("Worker.Fetch", &FetchArgs{
				MapID: mapID, AttemptID: attemptID, ReduceID: reduceID,
			}, &reply)
			client.Close()
			if err == nil {
				return reply.KVs, nil
			}
		}
		lastErr = err
		time.Sleep(200 * time.Millisecond)
	}
	if lastErr == nil {
		lastErr = errors.New("fetch failed")
	}
	return nil, fmt.Errorf("fetch from %s: %w", addr, lastErr)
}

// SubmitOutput saves a reduce result as mr-out-X on the coordinator.
func (c *Coordinator) SubmitOutput(args *OutputArgs, reply *OutputReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.persistErr != nil {
		return c.persistErr
	}
	if args.ReduceID < 0 || args.ReduceID >= len(c.reduceTasks) || c.mapsDone != len(c.mapTasks) {
		return nil
	}
	t := &c.reduceTasks[args.ReduceID]
	if t.state == completed {
		reply.Accepted = t.winner == args.AttemptID
		return nil
	}
	if t.state != inProgress || !hasAttempt(*t, args.AttemptID, args.WorkerID) {
		return nil
	}

	outputPath, err := coordinatorOutputPath(args.ReduceID)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(filepath.Dir(outputPath), fmt.Sprintf(".mr-out-%d-*", args.ReduceID))
	if err != nil {
		return err
	}
	tmpName := f.Name()
	defer os.Remove(tmpName)
	if _, err = f.Write(args.Data); err == nil {
		err = f.Sync()
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err := os.Rename(tmpName, outputPath); err != nil {
		return err
	}

	old := *t
	t.state = completed
	t.winner = args.AttemptID
	c.reducesDone++
	if err := c.saveState(); err != nil {
		*t = old
		c.reducesDone--
		c.persistErr = err
		return err
	}
	reply.Accepted = true
	return nil
}

// ReportLostMap marks a map task for re-execution when its output is lost.
func (c *Coordinator) ReportLostMap(args *LostMapArgs, reply *LostMapReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.persistErr != nil {
		return c.persistErr
	}
	if args.MapID < 0 || args.MapID >= len(c.mapTasks) {
		return nil
	}
	mapTask := &c.mapTasks[args.MapID]
	if mapTask.state != completed || mapTask.winner != args.AttemptID {
		return nil
	}

	oldMap := *mapTask
	oldReduces := append([]task(nil), c.reduceTasks...)
	oldMapsDone, oldReducesDone := c.mapsDone, c.reducesDone
	*mapTask = task{}
	c.mapsDone--
	for i := range c.reduceTasks {
		c.reduceTasks[i] = task{}
	}
	c.reducesDone = 0
	if err := c.saveState(); err != nil {
		*mapTask = oldMap
		copy(c.reduceTasks, oldReduces)
		c.mapsDone, c.reducesDone = oldMapsDone, oldReducesDone
		c.persistErr = err
		return err
	}
	reply.Invalidated = true

	for i := range oldReduces {
		outputPath, err := coordinatorOutputPath(i)
		if err != nil {
			return err
		}
		if err := os.Remove(outputPath); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("remove stale reduce output %d: %w", i, err)
		}
	}
	return nil
}

func coordinatorOutputPath(reduceID int) (string, error) {
	dir := os.Getenv("MR_OUTPUT_DIR")
	if dir == "" {
		dir = "."
	}
	if err := os.MkdirAll(dir, 0755); err != nil {
		return "", fmt.Errorf("create coordinator output directory: %w", err)
	}
	return filepath.Join(dir, fmt.Sprintf("mr-out-%d", reduceID)), nil
}

func hasAttempt(t task, attemptID uint64, workerID string) bool {
	for _, a := range t.attempts {
		if a.ID == attemptID && a.WorkerID == workerID {
			return true
		}
	}
	return false
}
