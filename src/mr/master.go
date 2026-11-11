package mr

import (
	"fmt"
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"sync"
	"time"
)

var taskCount = 0

type TaskStatus int
type TaskType int

const (
	TaskNew TaskStatus = iota
	TaskRunning
	TaskCompleted
)

const (
	TaskMap TaskType = iota
	TaskReduce
)

type Task struct {
	TaskId      int
	Type        TaskType
	InputFiles  []string
	OutputFiles []string
	Status      TaskStatus
	AssignedAt  time.Time
}

type Master struct {
	// Your definitions here.
	MapTasks           []Task
	ReduceTasks        []Task
	IntermediatesFiles map[int][]string // list of intermediates files to init ReduceTasks, each reduce will consume multiple input files
	ReduceWorkers      int
	MapWorkers         int
	mu                 sync.Mutex
}

// Your code here -- RPC handlers for the worker to call.

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (m *Master) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

func (m *Master) UpdateTaskStatus(args *UpdateTaskStatusArgs, reply *UpdateTaskStatusReply) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	var listTasks []Task
	if args.Type == TaskMap {
		listTasks = m.MapTasks
	} else {
		listTasks = m.ReduceTasks
	}

	// log.Printf("list tasks %+v\n", listTasks)
	// log.Printf("task args %+v\n", args)

	for i, task := range listTasks {
		if task.TaskId == args.TaskId && !task.AssignedAt.IsZero() && time.Since(task.AssignedAt) <= 10*time.Second {
			task.Status = TaskCompleted
			task.OutputFiles = args.OutputFiles

			// todo optimize
			listTasks = append(listTasks[:i], listTasks[i+1:]...)
			if args.Type == TaskMap {
				m.MapTasks = listTasks
			} else {
				m.ReduceTasks = listTasks
			}

			if task.Type == TaskMap {
				// create Reduce tasks

				for _, outputFile := range task.OutputFiles {
					// todo handle concurrency
					var key, taskID int
					fmt.Sscanf(outputFile, "mr-out-map-%d-%d.json", &key, &taskID)
					m.IntermediatesFiles[key%m.ReduceWorkers] = append(m.IntermediatesFiles[key%m.ReduceWorkers], outputFile)
				}

				if len(m.MapTasks) == 0 {
					//  init reduce tasks
					// log.Printf("Intermediates files %+v\n", m.IntermediatesFiles)
					for _, files := range m.IntermediatesFiles {
						taskCount += 1
						newReduceTask := Task{TaskId: taskCount, Type: TaskReduce, InputFiles: files, Status: TaskNew}
						m.ReduceTasks = append(m.ReduceTasks, newReduceTask)
					}
				}
			}

			reply.Response = "OK"
			return nil

		}
	}
	reply.Response = "TaskNotFound or Too Old"
	return nil
}

func (m *Master) GetNextTask(args *GetNextTaskArgs, reply *GetNextTaskReply) error {
	// todo handle concurrency
	m.mu.Lock()
	defer m.mu.Unlock()
	for i, task := range m.MapTasks {
		//  only assign Reduce task once there's no Map tasks left
		if task.Status == TaskNew && task.Type == TaskMap {
			reply.NextTask = task
			m.MapTasks[i].Status = TaskRunning
			m.MapTasks[i].AssignedAt = time.Now()
			reply.Message = "OK"

			time.AfterFunc(10*time.Second, func() {
				m.mu.Lock()
				defer m.mu.Unlock()

				for j := range m.MapTasks {
					if m.MapTasks[j].TaskId == task.TaskId {
						// make it new
						m.MapTasks[j].Status = TaskNew
						m.MapTasks[j].AssignedAt = time.Time{}
					}
				}
			})
			return nil
		}
	}

	// check if no pending MapTask
	hasPendingMap := len(m.MapTasks) > 0
	// log.Printf("len map %+v\n", len(m.MapTasks))
	// log.Printf("len map %+v\n", len(m.ReduceTasks))
	// no new map
	if hasPendingMap {
		reply.Message = "Pls wait"
		return fmt.Errorf("Pls wait")
	}

	for i, task := range m.ReduceTasks {
		//  only assign Reduce task once there's no Map tasks left
		if task.Status == TaskNew {
			reply.NextTask = task
			m.ReduceTasks[i].Status = TaskRunning
			m.ReduceTasks[i].AssignedAt = time.Now()
			reply.Message = "OK"

			time.AfterFunc(10*time.Second, func() {
				m.mu.Lock()
				defer m.mu.Unlock()

				for j := range m.ReduceTasks {
					if m.ReduceTasks[j].TaskId == task.TaskId {
						// make it new
						m.ReduceTasks[j].Status = TaskNew
						m.ReduceTasks[j].AssignedAt = time.Time{}
					}
				}
			})
			return nil
		}
	}
	reply.Message = "No task left"
	return fmt.Errorf(reply.Message)
}

// start a thread that listens for RPCs from worker.go
func (m *Master) server() {
	rpc.Register(m)
	rpc.HandleHTTP()
	//l, e := net.Listen("tcp", ":1234")
	sockname := masterSock()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatal("listen error:", e)
	}
	go http.Serve(l, nil)
}

// main/mrmaster.go calls Done() periodically to find out
// if the entire job has finished.
func (m *Master) Done() bool {
	ret := len(m.MapTasks) == 0 && len(m.ReduceTasks) == 0

	// Your code here.

	return ret
}

// create a Master.
// main/mrmaster.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeMaster(files []string, nReduce int) *Master {
	m := Master{ReduceWorkers: nReduce, MapWorkers: len(files)}
	m.IntermediatesFiles = make(map[int][]string)

	// Your code here.
	// Create MapTask
	for _, file := range files {
		taskCount += 1
		task := Task{TaskId: taskCount, Type: TaskMap, InputFiles: []string{file}, Status: TaskNew}
		m.MapTasks = append(m.MapTasks, task)
	}

	m.server()
	return &m
}
