package mr

import "fmt"

//
// RPC definitions.
//
// remember to capitalize all names.
//

//
// example to show how to declare the arguments
// and reply for an RPC.
//

type ExampleArgs struct {
	X int
}

type ExampleReply struct {
	Y int
}

// Add your RPC definitions here.

type TaskType int

const (
	TWait TaskType = iota
	TMap
	TReduce
)

func (tt TaskType) String() string {
	switch tt {
	case TWait:
		return "Wait"
	case TMap:
		return "Map"
	case TReduce:
		return "Reduce"
	default:
		return fmt.Sprintf("TaskType(%d)", int(tt))
	}
}

type RequestTaskArgs struct{}

type RequestTaskReply struct {
	Type      TaskType
	Index     int
	InputFile string
	NReduce   int
	NMap      int
}

type ReportDoneArgs struct {
	Type  TaskType
	Index int
}

type ReportDoneReply struct{}
