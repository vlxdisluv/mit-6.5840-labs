package mr

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"
)
import "net"
import "os"
import "net/rpc"
import "net/http"

type CoordPhase int

const (
	CMap CoordPhase = iota
	CReduce
	CDone
)

type TaskState int

const (
	TIdle TaskState = iota
	TInProgress
	TDone
)

func (s TaskState) String() string {
	switch s {
	case TIdle:
		return "Idle"
	case TInProgress:
		return "InProgress"
	case TDone:
		return "Done"
	default:
		return fmt.Sprintf("TaskState(%d)", int(s))
	}
}

type Task struct {
	inputFile string
	state     TaskState
	timestamp time.Time
}

type Coordinator struct {
	idleTimeout time.Duration
	nReduce     int

	phase       CoordPhase
	mapTasks    []Task
	reduceTasks []Task
	mu          sync.Mutex

	cancel context.CancelFunc
}

// Your code here -- RPC handlers for the worker to call.

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	log.Printf("coordinator: got Example RPC, args.X = %d", args.X)
	reply.Y = args.X + 1
	return nil
}

func (c *Coordinator) RequestTask(args *RequestTaskArgs, reply *RequestTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.phase == CMap {
		idleIdx := -1

		for i := 0; i < len(c.mapTasks); i++ {
			if c.mapTasks[i].state == TIdle {
				idleIdx = i
				break
			}
		}

		if idleIdx == -1 {
			reply.Type = TWait
			return nil
		}

		reply.Type = TMap
		reply.Index = idleIdx
		reply.NMap = len(c.mapTasks)
		reply.NReduce = c.nReduce
		reply.InputFile = c.mapTasks[idleIdx].inputFile

		oldState := c.mapTasks[idleIdx].state
		c.mapTasks[idleIdx].state = TInProgress
		c.mapTasks[idleIdx].timestamp = time.Now()

		fmt.Printf("map task %d: state %s -> %s\n", idleIdx, oldState, c.mapTasks[idleIdx].state)
	}

	if c.phase == CReduce {
		fmt.Printf("not implemented \n")
	}

	return nil
}

func (c *Coordinator) ReportDone(args *ReportDoneArgs, reply *ReportDoneReply) error {
	// core logic task status switching
	c.mu.Lock()
	defer c.mu.Unlock()

	if args.Index < 0 || args.Index >= len(c.mapTasks) {
		return fmt.Errorf("bad map task index %d", args.Index)
	}

	if args.Type == TMap {
		if c.mapTasks[args.Index].state == TDone {
			return nil
		}

		oldState := c.mapTasks[args.Index].state
		c.mapTasks[args.Index].state = TDone
		c.mapTasks[args.Index].timestamp = time.Time{}

		fmt.Printf("map task %d: state %s -> %s\n", args.Index, oldState, c.mapTasks[args.Index].state)
	}

	return nil
}

// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server(sockname string) {
	rpc.Register(c)
	rpc.HandleHTTP()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatalf("listen error %s: %v", sockname, e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	ret := false

	// Your code here.
	//c.cancel()

	return ret
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(sockname string, files []string, nReduce int) *Coordinator {
	mapTasks := make([]Task, 0, len(files))

	for idx, f := range files {
		fmt.Printf("File idx: %d, name: %s, state: %s \n", idx, f, TIdle)
		mTask := Task{
			inputFile: f,
			state:     TIdle,
		}
		mapTasks = append(mapTasks, mTask)
	}

	reduceTasks := make([]Task, 0, nReduce)

	for i := 0; i < nReduce; i++ {
		rTask := Task{
			state: TIdle,
		}
		reduceTasks = append(reduceTasks, rTask)
	}

	c := Coordinator{
		idleTimeout: 10 * time.Second,
		nReduce:     nReduce,

		phase:       CMap,
		mapTasks:    mapTasks,
		reduceTasks: reduceTasks,
	}

	// init c.reaper for long in-progress task
	ctx, cancel := context.WithCancel(context.Background())
	c.cancel = cancel
	go c.reaper(ctx)

	c.server(sockname)
	return &c
}

func (c *Coordinator) reaper(ctx context.Context) {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			log.Println("Reaper is closed by context reason")
			return
		case <-ticker.C:
			c.mu.Lock()
			if c.phase == CMap {
				for i := range c.mapTasks {
					t := &c.mapTasks[i]
					if t.state == TInProgress && time.Since(t.timestamp) > c.idleTimeout {
						t.state = TIdle
						t.timestamp = time.Time{}
						log.Printf("reaper: map task %d timed out (>%v), requeued -> TIdle", i, c.idleTimeout)
					}
				}
			}

			c.mu.Unlock()
		}
	}
}
