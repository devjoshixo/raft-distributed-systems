package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"log"
	"net/rpc"
	"os"
	"sort"
	"time"
)

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

var coordSockName string // socket for coordinator

// main/mrworker.go calls this function.
func Worker(sockname string, mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	coordSockName = sockname

	for {
		workerreply := getTask()
		switch workerreply.TaskType {
		case MapTask:
			doMap(workerreply, mapf)
		case ReduceTask:
			doReduce(workerreply, reducef)
		case WaitTask:
			time.Sleep(1 * time.Second)
		case DoneTask:
			return
		}
	}

}

func doMap(worker GetTaskReply, mapf func(string, string) []KeyValue) {
	data, err := os.ReadFile(worker.Filename)
	if err != nil {
		log.Fatalf("Got an error readin the file:%v", err)
	}

	kva := mapf(worker.Filename, string(data))
	buckets := make([][]KeyValue, worker.NReduce)

	for _, kv := range kva {
		b := ihash(kv.Key) % worker.NReduce
		buckets[b] = append(buckets[b], kv)
	}

	for y := 0; y < worker.NReduce; y++ {
		tmpfile, err := os.CreateTemp(".", "mr-tmp-*")
		if err != nil {
			log.Fatal("Error in creating temp file")
		}

		enc := json.NewEncoder(tmpfile)

		for _, kv := range buckets[y] {
			enc.Encode(&kv)
		}

		tmpfile.Close()
		os.Rename(tmpfile.Name(), fmt.Sprintf("mr-%d-%d", worker.TaskID, y))
	}

	reportTask(worker.TaskType, worker.TaskID)

	fmt.Printf("map produced %d pairs\n", len(kva))
}

func doReduce(worker GetTaskReply, reducef func(string, []string) string) {
	kva := []KeyValue{}
	for i := 0; i < worker.NMap; i++ {
		name := fmt.Sprintf("mr-%d-%d", i, worker.TaskID)
		file, err := os.Open(name)
		if err != nil {
			log.Fatalf("Could not read the file")
		}

		dec := json.NewDecoder(file)

		for {
			var kv KeyValue
			if err := dec.Decode(&kv); err != nil {
				break
			}
			kva = append(kva, kv)
		}
		file.Close()

	}

	sort.Slice(kva, func(i, j int) bool {
		return kva[i].Key < kva[j].Key
	})

	tmpfile, _ := os.CreateTemp(".", "mr-tmp-*")

	i := 0
	for i < len(kva) {
		j := i + 1
		for j < len(kva) && kva[i].Key == kva[j].Key {
			j++
		}

		values := []string{}
		for k := i; k < j; k++ {
			values = append(values, kva[k].Value)
		}

		output := reducef(kva[i].Key, values)
		fmt.Fprintf(tmpfile, "%v %v\n", kva[i].Key, output)
		i = j
	}

	tmpfile.Close()
	os.Rename(tmpfile.Name(), fmt.Sprintf("mr-out-%d", worker.TaskID))
	reportTask(worker.TaskType, worker.TaskID)
}

func getTask() GetTaskReply {
	args := GetTaskArgs{}

	reply := GetTaskReply{}

	ok := call("Coordinator.GetTask", &args, &reply)
	if !ok {
		fmt.Println("Got an error in calling the coordinator")
	}
	return reply
}

func reportTask(taskType int, taskID int) {
	args := ReportTaskArgs{TaskType: taskType, TaskID: taskID}

	reply := ReportTaskReply{}

	ok := call("Coordinator.ReportTask", &args, &reply)
	if !ok {
		fmt.Println("Got an error in calling the coordinator")
	}
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	c, err := rpc.DialHTTP("unix", coordSockName)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	if err := c.Call(rpcname, args, reply); err == nil {
		return true
	}

	log.Printf("%d: call failed err %v", os.Getpid(), err)
	return false
}
