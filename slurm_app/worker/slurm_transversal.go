// slurm_transversal.go — counts ALL transversals in a Latin square.
//
// Build:
//
//	GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -o slurm_transversal slurm_transversal.go
//
// Usage:
//
//	./slurm_transversal input.json output.json
//
// Sharding: set shard_index and shard_total in input JSON to split work across nodes.
// Each shard processes columns where col % shard_total == shard_index (row 0 split).
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// входные данные с джейсона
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
}

// глобальные счётчики
var totalFound int64
var totalBacktracks int64

type solver struct {
	square  [][]int
	n       int
	colUsed []bool
	symUsed []bool
	found   int64
	btracks int64
	// flushedBt это сколько уже отправили в atomic
	flushedBt int64
}

// обновлять atomic не на каждый шаг а порциями (иначе медленно)
const flushEvery = 4194304 // это 2^22 если что

func (sv *solver) search(row int) {
	if row == sv.n {
		sv.found = sv.found + 1
		return
	}
	for j := 0; j < sv.n; j++ {
		if sv.colUsed[j] == true {
			continue
		}
		symbol := sv.square[row][j] - 1 // переводим в 0..n-1
		if sv.symUsed[symbol] {
			continue
		}
		sv.btracks++
		delta := sv.btracks - sv.flushedBt
		if delta >= flushEvery {
			atomic.AddInt64(&totalBacktracks, delta)
			sv.flushedBt = sv.btracks
		}
		sv.colUsed[j] = true
		sv.symUsed[symbol] = true
		sv.search(row + 1)
		sv.colUsed[j] = false
		sv.symUsed[symbol] = false
	}
}

func searchParallel(square [][]int, n, shardIdx, shardTotal int) {
	wg := sync.WaitGroup{}
	ticker := time.NewTicker(10 * time.Second)
	done := make(chan struct{})

	// вывод прогресса
	go func() {
		for {
			select {
			case <-ticker.C:
				t1 := atomic.LoadInt64(&totalFound)
				t2 := atomic.LoadInt64(&totalBacktracks)
				fmt.Printf("[progress] transversals=%d backtracks=%d\n", t1, t2)
			case <-done:
				ticker.Stop()
				return
			}
		}
	}()

	// делим первую строку по шардам: col % shardTotal == shardIdx
	for col := shardIdx; col < n; col = col + shardTotal {
		firstSym := square[0][col] - 1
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
		}(col, firstSym)
	}

	wg.Wait()
	close(done)
}

func getResources(t0 time.Time) ResourceStats {
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)

	ms := runtime.MemStats{}
	runtime.ReadMemStats(&ms)

	userSec := float64(ru.Utime.Sec)
	userSec += float64(ru.Utime.Usec) / 1000000.0
	sysSec := float64(ru.Stime.Sec) + float64(ru.Stime.Usec)/1e6

	r := ResourceStats{}
	r.WallTimeSec = time.Since(t0).Seconds()
	r.CPUUserSec = userSec
	r.CPUSysSec = sysSec
	r.CPUTotalSec = userSec + sysSec
	r.NumCPU = runtime.NumCPU()
	r.MemAllocMB = float64(ms.Alloc) / 1024.0 / 1024.0
	r.MemSysMB = float64(ms.Sys) / 1024 / 1024
	r.MemPeakMB = float64(ms.TotalAlloc) / 1024 / 1024
	return r
}

func main() {
	if len(os.Args) < 3 {
		fmt.Fprintln(os.Stderr, "Usage: slurm_transversal input.json output.json")
		os.Exit(1)
	}

	inPath := os.Args[1]
	outPath := os.Args[2]

	bytes, err := os.ReadFile(inPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "read input: %v\n", err)
		os.Exit(1)
	}

	var task Input
	err = json.Unmarshal(bytes, &task)
	if err != nil {
		fmt.Fprintf(os.Stderr, "parse input: %v\n", err)
		os.Exit(1)
	}

	shardIdx := task.ShardIndex
	shardTotal := task.ShardTotal
	if shardTotal <= 0 {
		shardTotal = 1
	}

	// slurm выделяет ядра — не запускать лишние потоки
	maxProcs := runtime.NumCPU()
	envcpus := os.Getenv("SLURM_CPUS_PER_TASK")
	if envcpus != "" {
		n, e := strconv.Atoi(envcpus)
		if e == nil && n > 0 {
			maxProcs = n
		}
	}
	runtime.GOMAXPROCS(maxProcs)

	approxGoroutines := (task.N + shardTotal - 1) / shardTotal
	fmt.Printf("[info] n=%d  num_cpu=%d  gomaxprocs=%d  shard=%d/%d  goroutines=%d\n",
		task.N, runtime.NumCPU(), maxProcs, shardIdx, shardTotal, approxGoroutines)

	tStart := time.Now()
	searchParallel(task.Square, task.N, shardIdx, shardTotal)

	stats := getResources(tStart)
	out := Output{
		TaskID:            task.TaskID,
		N:                 task.N,
		ShardIndex:        shardIdx,
		ShardTotal:        shardTotal,
		TransversalsFound: totalFound,
		Backtracks:        totalBacktracks,
		Resources:         stats,
	}

	fmt.Printf("[result] shard=%d/%d transversals=%d backtracks=%d wall=%.3fs cpu=%.3fs\n",
		shardIdx, shardTotal, totalFound, totalBacktracks,
		stats.WallTimeSec, stats.CPUTotalSec)

	jsonBytes, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "marshal: %v\n", err)
		os.Exit(1)
	}
	err = os.WriteFile(outPath, jsonBytes, 0644)
	if err != nil {
		fmt.Fprintf(os.Stderr, "write output: %v\n", err)
		os.Exit(1)
	}
}
