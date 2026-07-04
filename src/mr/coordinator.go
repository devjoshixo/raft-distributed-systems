package mr

import (
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

type Task struct {
	state     string
	startTime time.Time
}

type Coordinator struct {
	// Your definitions here.
	mu          sync.Mutex
	mapTasks    []Task
	reduceTasks []Task
	files       []string
	nReduce     int
	nMap        int
}

// Your code here -- RPC handlers for the worker to call.

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
// func (c *Coordinator) Example(args *GetTaskArgs, reply *GetTaskReply) error {
// 	reply.Y = args.X + 1
// 	return nil
// }

func (c *Coordinator) GetTask(args *GetTaskArgs, reply *GetTaskReply) error {
	mapCompleted := true
	c.mu.Lock()
	defer c.mu.Unlock()

	for i, mt := range c.mapTasks {
		if mt.state == "in-progress" {
			if time.Since(mt.startTime) > 10*time.Second {
				c.mapTasks[i].state = "idle"
			}
		}
	}
	for i, mt := range c.reduceTasks {
		if mt.state == "in-progress" {
			if time.Since(mt.startTime) > 10*time.Second {
				c.reduceTasks[i].state = "idle"
			}
		}
	}

	for i, mt := range c.mapTasks {
		if mt.state == "idle" {
			reply.TaskID = i
			reply.NMap = c.nMap
			reply.NReduce = c.nReduce
			reply.TaskType = MapTask
			reply.Filename = c.files[i]
			c.mapTasks[i].state = "in-progress"
			c.mapTasks[i].startTime = time.Now()
			return nil
		}
		if mt.state == "in-progress" {
			mapCompleted = false
		}
	}

	if mapCompleted {
		reduceCompleted := true
		for i, rt := range c.reduceTasks {
			if rt.state == "idle" {
				reply.TaskID = i
				reply.TaskType = ReduceTask
				reply.NMap = c.nMap
				reply.NReduce = c.nReduce
				c.reduceTasks[i].state = "in-progress"
				c.reduceTasks[i].startTime = time.Now()
				return nil
			}
			if rt.state == "in-progress" {
				reduceCompleted = false
			}
		}
		if reduceCompleted {
			reply.TaskType = DoneTask
		}
	} else {
		reply.TaskType = WaitTask
	}
	return nil
}

func (c *Coordinator) ReportTask(args *ReportTaskArgs, reply *ReportTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if args.TaskType == MapTask {
		c.mapTasks[args.TaskID].state = "completed"
	} else if args.TaskType == ReduceTask {
		c.reduceTasks[args.TaskID].state = "completed"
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
	ret := true
	c.mu.Lock()
	for _, t := range c.reduceTasks {
		if t.state != "completed" {
			ret = false
			break
		}
	}
	c.mu.Unlock()
	return ret
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(sockname string, files []string, nReduce int) *Coordinator {
	c := Coordinator{
		files:       files,
		nReduce:     nReduce,
		nMap:        len(files),
		mapTasks:    make([]Task, len(files)),
		reduceTasks: make([]Task, nReduce),
	}

	for i := range c.mapTasks {
		c.mapTasks[i].state = "idle"
	}
	for i := range c.reduceTasks {
		c.reduceTasks[i].state = "idle"
	}

	// Your code here.

	c.server(sockname)
	return &c
}
