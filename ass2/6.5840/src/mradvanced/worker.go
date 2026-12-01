package mradvanced

import (
	"bufio"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sort"
	"time"

	"6.5840/mr"
)

// Map functions return a slice of KeyValue.
type KeyValue = mr.KeyValue

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

// main/mrworker.go calls this function.
func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	workerID := newID()
	for {
		task := getTask(workerID)

		switch task.Type {
		case MapTask:
			stop := startProgress(task.Type, task.ID) // 2.3
			doMap(mapf, task)
			stop() // 2.3
			reportTask(workerID, task)
		case ReduceTask:
			stop := startProgress(task.Type, task.ID) // 2.3
			doReduce(reducef, task)
			stop() // 2.3
			reportTask(workerID, task)
		case WaitTask:
			time.Sleep(time.Second)
		case ExitTask:
			return
		}
	}
}

// A process identity and per-request token survive all retries of an RPC.
func newID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		log.Fatalf("generate worker ID: %v", err)
	}
	return hex.EncodeToString(b[:])
}

func getTask(workerID string) GetTaskReply {
	args := GetTaskArgs{WorkerID: workerID, RequestID: newID()}
	for {
		var reply GetTaskReply
		if callWithRetry("Coordinator.GetTask", &args, &reply) {
			return reply
		}
		time.Sleep(time.Second)
	}
}

func reportTask(workerID string, task GetTaskReply) {
	args := ReportTaskArgs{Type: task.Type, ID: task.ID, WorkerID: workerID, AttemptID: task.AttemptID}
	for {
		var reply ReportTaskReply
		if callWithRetry("Coordinator.ReportTask", &args, &reply) {
			return
		}
		time.Sleep(time.Second)
	}
}

// doMap writes nReduce intermediate files mr-<map>-<reduce>.
// TODO
func doMap(mapf func(string, string) []KeyValue, t GetTaskReply) {
	// 1. read the book
	content, err := os.ReadFile(t.File)
	if err != nil {
		log.Fatalf("cannot read %v", t.File)
	}
	kva := mapf(t.File, string(content))
	setProgress(0.5) // 2.3
	slowIfAsked()    // 2.3: test only, slows this worker when MR_SLOW is set
	buckets := make([][]KeyValue, t.NReduce)
	for _, kv := range kva {
		r := ihash(kv.Key) % t.NReduce
		buckets[r] = append(buckets[r], kv)
	}
	for r, bucket := range buckets {
		tmp, err := os.CreateTemp(".", "mr-tmp-")
		if err != nil {
			log.Fatalf("cannot create temp file")
		}
		enc := json.NewEncoder(tmp)
		for _, kv := range bucket {
			if err := enc.Encode(&kv); err != nil {
				log.Fatalf("cannot write json")
			}
		}
		tmp.Close()
		os.Rename(tmp.Name(), fmt.Sprintf("mr-%d-%d", t.ID, r))
		setProgress(0.5 + 0.5*float64(r+1)/float64(t.NReduce)) // 2.3
	}
}

// doReduce merges bucket t.ID from all map tasks into mr-out-<ID>.
func doReduce(reducef func(string, []string) string, t GetTaskReply) {
	var kva []KeyValue
	for m := 0; m < t.NMap; m++ {
		f, err := os.Open(fmt.Sprintf("mr-%d-%d", m, t.ID))
		if err != nil {
			log.Fatalf("cannot open intermediate file: %v", err)
		}
		dec := json.NewDecoder(f)
		for {
			var kv KeyValue
			if err := dec.Decode(&kv); err == io.EOF {
				break
			} else if err != nil {
				log.Fatalf("cannot decode: %v", err)
			}
			kva = append(kva, kv)
		}
		f.Close()
	}
	sort.Slice(kva, func(i, j int) bool { return kva[i].Key < kva[j].Key })
	out, err := os.CreateTemp(".", "mr-out-tmp-")
	if err != nil {
		log.Fatalf("cannot create temp file: %v", err)
	}
	for i := 0; i < len(kva); {
		j := i
		var values []string
		for ; j < len(kva) && kva[j].Key == kva[i].Key; j++ {
			values = append(values, kva[j].Value)
		}
		fmt.Fprintf(out, "%v %v\n", kva[i].Key, reducef(kva[i].Key, values))
		i = j
	}
	out.Close()
	os.Rename(out.Name(), fmt.Sprintf("mr-out-%d", t.ID))
}

// example function to show how to make an RPC call to the coordinator.
//
// the RPC argument and reply types are defined in rpc.go.
func CallExample() {

	// declare an argument structure.
	args := ExampleArgs{}

	// fill in the argument(s).
	args.X = 99

	// declare a reply structure.
	reply := ExampleReply{}

	// send the RPC request, wait for the reply.
	// the "Coordinator.Example" tells the
	// receiving server that we'd like to call
	// the Example() method of struct Coordinator.
	ok := call("Coordinator.Example", &args, &reply)
	if ok {
		// reply.Y should be 100.
		fmt.Printf("reply.Y %v\n", reply.Y)
	} else {
		fmt.Printf("call failed!\n")
	}
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong or the coordinator has exited.
func call(rpcname string, args interface{}, reply interface{}) bool {
	conn, err := net.DialTimeout("unix", coordinatorSock(), time.Second)
	if err != nil {
		return false
	}
	defer conn.Close()
	if err = conn.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
		return false
	}
	if _, err = io.WriteString(conn, "CONNECT "+rpc.DefaultRPCPath+" HTTP/1.0\n\n"); err != nil {
		return false
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), &http.Request{Method: "CONNECT"})
	if err != nil || resp.Status != "200 Connected to Go RPC" {
		return false
	}
	client := rpc.NewClient(conn)
	defer client.Close()
	return client.Call(rpcname, args, reply) == nil
}
