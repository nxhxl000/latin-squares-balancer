// transversal_worker.go — BOINC worker for transversal counting.
//
// Exhaustive parallel search, supports sharding across multiple WUs.
//
// Build:
//
//	GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -o transversal_worker transversal_worker.go
//
// Usage (called by BOINC client):
//
//	./transversal_worker input.json output.json
//
// Input JSON:
//
//	{task_id, n, square, shard_index (opt), shard_total (opt)}
//
// Output JSON:
//
//	{task_id, n, shard_index, shard_total, transversals_found, backtracks, resources}
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

func resolveSoftLink(name string) (string, error) {
	b, err := os.ReadFile(name)
	if err != nil {
		return name, err
	}
	txt := strings.TrimSpace(string(b))
	prefix := "<soft_link>"
	suffix := "</soft_link>"
	if strings.HasPrefix(txt, prefix) && strings.HasSuffix(txt, suffix) {
		inner := txt[len(prefix) : len(txt)-len(suffix)]
		inner = strings.TrimSpace(inner)
		return inner, nil
	}
	return name, nil
}

func readBoincFile(fname string) ([]byte, error) {
	p, e := resolveSoftLink(fname)
	if e != nil {
		return nil, e
	}
	return os.ReadFile(p)
}

func writeBoincFile(fname string, data []byte) error {
	p, err := resolveSoftLink(fname)
	if err != nil {
		p = fname // fallback
	}
	return os.WriteFile(p, data, 0644)
}

type Input struct {
	TaskID     string  `json:"task_id"`
	N          int     `json:"n"`
	Square     [][]int `json:"square"`
	ShardIndex int     `json:"shard_index"`
	ShardTotal int     `json:"shard_total"`
}

type ResourceStats struct {
	WallTimeSec float64 `json:"wall_time_sec"`
	CPUUserSec  float64 `json:"cpu_user_sec"`
	CPUSysSec   float64 `json:"cpu_sys_sec"`
	CPUTotalSec float64 `json:"cpu_total_sec"`
	NumCPU      int     `json:"num_cpu"`
	MemAllocMB  float64 `json:"mem_alloc_mb"`
	MemSysMB    float64 `json:"mem_sys_mb"`
	MemPeakMB   float64 `json:"mem_peak_mb"`
}

type Output struct {
	TaskID            string        `json:"task_id"`
	N                 int           `json:"n"`
	ShardIndex        int           `json:"shard_index"`
	ShardTotal        int           `json:"shard_total"`
	TransversalsFound int64         `json:"transversals_found"`
	Backtracks        int64         `json:"backtracks"`
	Resources         ResourceStats `json:"resources"`
	Hostname          string        `json:"hostname"`
	CompStartTime     string        `json:"comp_start_time"`
	CompFinishTime    string        `json:"comp_finish_time"`
}

var totalFound int64
var totalBacktracks int64

type solver struct {
	square    [][]int
	n         int
	colUsed   []bool
	symUsed   []bool
	found     int64
	btracks   int64
	flushedBt int64
}

const flushEvery = 1 << 22

func (sv *solver) search(row int) {
	if row == sv.n {
		sv.found++
		return
	}
	for c := 0; c < sv.n; c++ {
		if sv.colUsed[c] {
			continue
		}
		s := sv.square[row][c] - 1
		if sv.symUsed[s] {
			continue
		}
		sv.btracks = sv.btracks + 1
		if sv.btracks-sv.flushedBt >= flushEvery {
			atomic.AddInt64(&totalBacktracks, sv.btracks-sv.flushedBt)
			sv.flushedBt = sv.btracks
		}
		sv.colUsed[c] = true
		sv.symUsed[s] = true
		sv.search(row + 1)
		sv.colUsed[c] = false
		sv.symUsed[s] = false
	}
}

func searchParallel(square [][]int, n, shardIdx, shardTotal int) {
	var wg sync.WaitGroup
	// лог реже чем в slurm версии — чтобы не спамить
	logTicker := time.NewTicker(30 * time.Second)
	done := make(chan struct{})

	go func() {
		for {
			select {
			case <-logTicker.C:
				fmt.Printf("[progress] shard=%d/%d transversals=%d backtracks=%d\n",
					shardIdx, shardTotal,
					atomic.LoadInt64(&totalFound), atomic.LoadInt64(&totalBacktracks))
			case <-done:
				logTicker.Stop()
				return
			}
		}
	}()

	for col := shardIdx; col < n; col += shardTotal {
		sym0 := square[0][col] - 1
		wg.Add(1)
		go func(startCol, startSym int) {
			defer wg.Done()
			sv := &solver{
				square:  square,
				n:       n,
				colUsed: make([]bool, n),
				symUsed: make([]bool, n),
			}
			sv.colUsed[startCol] = true
			sv.symUsed[startSym] = true
			sv.search(1)
			atomic.AddInt64(&totalFound, sv.found)
			atomic.AddInt64(&totalBacktracks, sv.btracks-sv.flushedBt)
		}(col, sym0)
	}

	wg.Wait()
	close(done)
}

func getResources(started time.Time) ResourceStats {
	var ru syscall.Rusage
	syscall.Getrusage(syscall.RUSAGE_SELF, &ru)

	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)

	u := float64(ru.Utime.Sec) + float64(ru.Utime.Usec)/1e6
	s := float64(ru.Stime.Sec) + float64(ru.Stime.Usec)/1e6

	return ResourceStats{
		WallTimeSec: time.Since(started).Seconds(),
		CPUUserSec:  u,
		CPUSysSec:   s,
		CPUTotalSec: u + s,
		NumCPU:      runtime.NumCPU(),
		MemAllocMB:  float64(ms.Alloc) / 1024 / 1024,
		MemSysMB:    float64(ms.Sys) / 1024 / 1024,
		MemPeakMB:   float64(ms.TotalAlloc) / 1024 / 1024,
	}
}

func main() {
	if len(os.Args) < 3 {
		fmt.Fprintln(os.Stderr, "Usage: transversal_worker input.json output.json")
		os.Exit(1)
	}

	inputName := os.Args[1]
	outputName := os.Args[2]

	raw, err := readBoincFile(inputName)
	if err != nil {
		fmt.Fprintf(os.Stderr, "read input: %v\n", err)
		os.Exit(1)
	}

	task := Input{}
	if err := json.Unmarshal(raw, &task); err != nil {
		fmt.Fprintf(os.Stderr, "parse input: %v\n", err)
		os.Exit(1)
	}

	shardIdx := task.ShardIndex
	shardTotal := task.ShardTotal
	if shardTotal <= 0 {
		shardTotal = 1
	}

	runtime.GOMAXPROCS(runtime.NumCPU())

	nG := (task.N + shardTotal - 1) / shardTotal
	fmt.Printf("[worker] task=%s n=%d num_cpu=%d shard=%d/%d goroutines=%d\n",
		task.TaskID, task.N, runtime.NumCPU(), shardIdx, shardTotal, nG)

	host, _ := os.Hostname()

	start := time.Now()
	searchParallel(task.Square, task.N, shardIdx, shardTotal)
	end := time.Now()

	res := getResources(start)
	out := Output{
		TaskID:            task.TaskID,
		N:                 task.N,
		ShardIndex:        shardIdx,
		ShardTotal:        shardTotal,
		TransversalsFound: totalFound,
		Backtracks:        totalBacktracks,
		Resources:         res,
		Hostname:          host,
		CompStartTime:     start.UTC().Format(time.RFC3339Nano),
		CompFinishTime:    end.UTC().Format(time.RFC3339Nano),
	}

	fmt.Printf("[worker] done shard=%d/%d transversals=%d backtracks=%d wall=%.3fs cpu=%.3fs\n",
		shardIdx, shardTotal, totalFound, totalBacktracks,
		res.WallTimeSec, res.CPUTotalSec)

	outJson, marshalErr := json.MarshalIndent(out, "", "  ")
	if marshalErr != nil {
		fmt.Fprintf(os.Stderr, "json: %v\n", marshalErr)
		os.Exit(1)
	}
	if err := writeBoincFile(outputName, outJson); err != nil {
		fmt.Fprintf(os.Stderr, "write output: %v\n", err)
		os.Exit(1)
	}

	// без этого файла boinc перезапускает задачу по кругу
	finishFile, _ := os.Create("boinc_finish_called")
	if finishFile != nil {
		finishFile.Close()
	}
}
