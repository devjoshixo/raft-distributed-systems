package mr

//
// RPC definitions.
//
// remember to capitalize all names.
//

const MapTask = 0
const ReduceTask = 1
const WaitTask = 2
const DoneTask = 3

//
// example to show how to declare the arguments
// and reply for an RPC.
//

type GetTaskReply struct {
	TaskType int
	TaskID   int
	Filename string
	NReduce  int
	NMap     int
}

type GetTaskArgs struct {
}

type ReportTaskReply struct {
}

type ReportTaskArgs struct {
	TaskType int
	TaskID   int
}

// Add your RPC definitions here.
