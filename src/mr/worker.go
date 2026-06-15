package mr

import (
	"encoding/json"
	"fmt"
	"sort"
	"time"
)
import "log"
import "net/rpc"
import "hash/fnv"
import "os"

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

type ByKey []KeyValue

// for sorting by key.
func (a ByKey) Len() int           { return len(a) }
func (a ByKey) Swap(i, j int)      { a[i], a[j] = a[j], a[i] }
func (a ByKey) Less(i, j int) bool { return a[i].Key < a[j].Key }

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

	fmt.Println(sockname)
	coordSockName = sockname

	// Your worker implementation here.
	for {
		res, err := RequestTask()
		if err != nil {
			return
		}

		if res.Type == TWait {
			fmt.Printf("Request Task result: %+v\n", res)
			time.Sleep(1 * time.Second)
			continue
		}

		if res.Type == TMap {
			bytes, err := os.ReadFile(res.InputFile)
			if err != nil {
				log.Println("cannot read file:", err)
				continue
			}

			kva := mapf(res.InputFile, string(bytes))
			sort.Sort(ByKey(kva))

			files := make([]*os.File, res.NReduce)
			encoders := make([]*json.Encoder, res.NReduce)
			for i := 0; i < res.NReduce; i++ {
				f, err := os.CreateTemp("", "mr-tmp-*")
				if err != nil {
					log.Fatalf("encode: %v", err)
				}
				files[i] = f
				encoders[i] = json.NewEncoder(f)
			}

			for _, kv := range kva {
				r := ihash(kv.Key) % res.NReduce
				if err := encoders[r].Encode(&kv); err != nil {
					log.Fatalf("encode: %v", err)
				}
			}

			for i, f := range files {
				f.Close()
				final := fmt.Sprintf("mr-%d-%d", res.Index, i)
				if err := os.Rename(f.Name(), final); err != nil {
					log.Fatalf("rename: %v", err)
				}
			}

			fmt.Printf("map task %d done\n", res.Index)
			ReportDone(res.Index, TMap)
		}
	}

	// uncomment to send the Example RPC to the coordinator.
	// CallExample()
}

func RequestTask() (*RequestTaskReply, error) {
	args := RequestTaskArgs{}
	reply := RequestTaskReply{}

	ok := call("Coordinator.RequestTask", &args, &reply)
	if ok == false {
		return nil, fmt.Errorf("RequestTask call is faled")
	}

	return &reply, nil
}

func ReportDone(taskIdx int, taskType TaskType) {
	args := ReportDoneArgs{
		Index: taskIdx,
		Type:  taskType,
	}
	reply := ReportDoneReply{}

	ok := call("Coordinator.ReportDone", &args, &reply)
	if ok == false {
		log.Printf("ReportDone call is faled")
		return
	}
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
