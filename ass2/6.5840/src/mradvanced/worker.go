package mradvanced

import (
	"bufio"
	"bytes"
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
	"path/filepath"
	"sort"
	"strconv"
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
	workRoot := os.Getenv("MR_WORKER_DIR")
	if workRoot != "" {
		if err := os.MkdirAll(workRoot, 0755); err != nil {
			log.Fatalf("create worker root: %v", err)
		}
	}
	workDir, err := os.MkdirTemp(workRoot, "mr-worker-"+workerID+"-")
	if err != nil {
		log.Fatalf("create worker directory: %v", err)
	}
	defer os.RemoveAll(workDir)
	address, closeServer, err := startFileServer(workDir)
	if err != nil {
		log.Fatalf("start worker file server: %v", err)
	}
	defer closeServer()

	for {
		task := getTask(workerID, address)

		switch task.Type {
		case MapTask:
			stop := startProgress(task.Type, task.ID) // 2.3
			doMap(mapf, task, workDir)
			stop() // 2.3
			reportTask(workerID, task)
		case ReduceTask:
			stop := startProgress(task.Type, task.ID) // 2.3
			data, err := doReduceRemote(reducef, task)
			stop() // 2.3
			if err != nil {
				log.Printf("reduce task %d attempt %d failed: %v", task.ID, task.AttemptID, err)
				continue
			}
			args := OutputArgs{ReduceID: task.ID, AttemptID: task.AttemptID, WorkerID: workerID, Data: data}
			for {
				var reply OutputReply
				if callWithRetry("Coordinator.SubmitOutput", &args, &reply) {
					break
				}
				time.Sleep(time.Second)
			}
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

func getTask(workerID, address string) GetTaskReply {
	args := GetTaskArgs{WorkerID: workerID, RequestID: newID(), Address: address}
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

// doMap writes nReduce intermediate files on the worker that ran this attempt.
func doMap(mapf func(string, string) []KeyValue, t GetTaskReply, workDir string) {
	kva := mapf(t.File, string(t.Input))
	setProgress(0.5) // 2.3
	slowIfAsked()    // 2.3: test only, slows this worker when MR_SLOW is set
	buckets := make([][]KeyValue, t.NReduce)
	for _, kv := range kva {
		r := ihash(kv.Key) % t.NReduce
		buckets[r] = append(buckets[r], kv)
	}
	for r, bucket := range buckets {
		tmp, err := os.CreateTemp(workDir, "mr-tmp-")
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
		os.Rename(tmp.Name(), intermediateName(workDir, t.ID, t.AttemptID, r))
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

func doReduceRemote(reducef func(string, []string) string, t GetTaskReply) ([]byte, error) {
	var kva []KeyValue
	for i, m := range t.MapOutputs {
		partition, err := fetchPartition(m.Address, m.MapID, m.AttemptID, t.ID)
		if err != nil {
			args := LostMapArgs{MapID: m.MapID, AttemptID: m.AttemptID}
			for {
				var reply LostMapReply
				if callWithRetry("Coordinator.ReportLostMap", &args, &reply) {
					break
				}
				time.Sleep(time.Second)
			}
			return nil, fmt.Errorf("fetch map %d attempt %d: %w", m.MapID, m.AttemptID, err)
		}
		kva = append(kva, partition...)
		setProgress(float64(i+1) / float64(len(t.MapOutputs)))
	}

	sort.Slice(kva, func(i, j int) bool { return kva[i].Key < kva[j].Key })
	var out bytes.Buffer
	for i := 0; i < len(kva); {
		j := i
		var values []string
		for ; j < len(kva) && kva[j].Key == kva[i].Key; j++ {
			values = append(values, kva[j].Value)
		}
		fmt.Fprintf(&out, "%v %v\n", kva[i].Key, reducef(kva[i].Key, values))
		i = j
	}
	setProgress(1)
	return out.Bytes(), nil
}

func intermediateName(workDir string, mapID int, attemptID uint64, reduceID int) string {
	return filepath.Join(workDir, fmt.Sprintf("mr-%d-%d-%d", mapID, attemptID, reduceID))
}

func startFileServer(workDir string) (string, func(), error) {
	listenAddress := os.Getenv("MR_WORKER_LISTEN")
	if listenAddress == "" {
		listenAddress = ":0"
	}
	listener, err := net.Listen("tcp", listenAddress)
	if err != nil {
		return "", nil, err
	}
	host, err := os.Hostname()
	if err != nil {
		listener.Close()
		return "", nil, err
	}
	server := rpc.NewServer()
	if err := server.RegisterName("Worker", &FileServer{WorkDir: workDir}); err != nil {
		listener.Close()
		return "", nil, err
	}
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go server.ServeConn(conn)
		}
	}()
	address := os.Getenv("MR_WORKER_ADDRESS")
	if address == "" {
		address = net.JoinHostPort(host, strconv.Itoa(listener.Addr().(*net.TCPAddr).Port))
	}
	return address, func() { listener.Close() }, nil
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
	conn, err := net.DialTimeout("tcp", coordinatorAddress(), time.Second)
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
