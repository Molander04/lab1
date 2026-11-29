package mr

import (
	"testing"
	"time"
)

func newCoordinatorForTest() *Coordinator {
	return &Coordinator{
		files:       []string{"a.txt", "b.txt"},
		nReduce:     1,
		mapTasks:    make([]task, 2),
		reduceTasks: make([]task, 1),
	}
}

func getTaskForTest(t *testing.T, c *Coordinator) GetTaskReply {
	t.Helper()

	var reply GetTaskReply
	if err := c.GetTask(&GetTaskArgs{}, &reply); err != nil {
		t.Fatalf("GetTask failed: %v", err)
	}
	return reply
}

func reportTaskForTest(t *testing.T, c *Coordinator, taskType TaskType, id int) {
	t.Helper()

	args := ReportTaskArgs{Type: taskType, ID: id}
	if err := c.ReportTask(&args, &ReportTaskReply{}); err != nil {
		t.Fatalf("ReportTask failed: %v", err)
	}
}

func TestCoordinatorTaskLifecycle(t *testing.T) {
	c := newCoordinatorForTest()

	if c.Done() {
		t.Fatal("Done() = true before any tasks are complete")
	}

	first := getTaskForTest(t, c)
	if first.Type != MapTask || first.ID != 0 {
		t.Fatalf("first task = %+v, want MapTask 0", first)
	}

	second := getTaskForTest(t, c)
	if second.Type != MapTask || second.ID != 1 {
		t.Fatalf("second task = %+v, want MapTask 1", second)
	}

	waiting := getTaskForTest(t, c)
	if waiting.Type != WaitTask {
		t.Fatalf("task while both maps are running = %v, want WaitTask", waiting.Type)
	}

	// A reduce task cannot complete before the map phase is finished.
	reportTaskForTest(t, c, ReduceTask, 0)

	// Reporting the same map task twice must not advance the map phase.
	reportTaskForTest(t, c, MapTask, 0)
	reportTaskForTest(t, c, MapTask, 0)

	waiting = getTaskForTest(t, c)
	if waiting.Type != WaitTask {
		t.Fatalf("task after reporting only map 0 = %v, want WaitTask", waiting.Type)
	}

	reportTaskForTest(t, c, MapTask, 1)

	reduce := getTaskForTest(t, c)
	if reduce.Type != ReduceTask || reduce.ID != 0 {
		t.Fatalf("task after maps complete = %+v, want ReduceTask 0", reduce)
	}

	reportTaskForTest(t, c, ReduceTask, 0)

	exit := getTaskForTest(t, c)
	if exit.Type != ExitTask {
		t.Fatalf("task after job complete = %v, want ExitTask", exit.Type)
	}
	if !c.Done() {
		t.Fatal("Done() = false after all tasks completed")
	}
}

func TestCoordinatorReassignsTimedOutTask(t *testing.T) {
	c := newCoordinatorForTest()
	c.mapTasks[0] = task{
		state:   inProgress,
		started: time.Now().Add(-taskTimeout - time.Second),
	}

	reply := getTaskForTest(t, c)
	if reply.Type != MapTask || reply.ID != 0 {
		t.Fatalf("task after timeout = %+v, want MapTask 0", reply)
	}
}
