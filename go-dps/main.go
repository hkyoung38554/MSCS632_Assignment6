package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"math/rand"
	"os"
	"sync"
	"time"
)

type Task struct {
	ID      int
	Payload string
}

type Result struct {
	TaskID    int
	Payload   string
	Processed string
	Worker    string
}

func main() {
	// Config from args or defaults
	numWorkers := 4
	numTasks := 50
	outPath := "go_results.csv"
	if len(os.Args) > 1 {
		fmt.Sscanf(os.Args[1], "%d", &numWorkers)
	}
	if len(os.Args) > 2 {
		fmt.Sscanf(os.Args[2], "%d", &numTasks)
	}
	if len(os.Args) > 3 {
		outPath = os.Args[3]
	}

	log.Printf("Start workers=%d tasks=%d out=%s", numWorkers, numTasks, outPath)

	// Context for cancellation if something goes wrong (e.g., file write error)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	tasks := make(chan Task)        // channel as the concurrency-safe queue
	results := make(chan Result, 8) // small buffer to decouple workers from writer

	// Start writer goroutine
	var writerErr error
	var writerWG sync.WaitGroup
	writerWG.Add(1)
	go func() {
		defer writerWG.Done()
		if err := writeResults(outPath, results); err != nil {
			writerErr = err
			log.Printf("writer error: %v", err)
			cancel() // signal workers to stop early
		}
	}()

	// Start worker pool
	var wg sync.WaitGroup
	for i := 0; i < numWorkers; i++ {
		wg.Add(1)
		go worker(ctx, i, tasks, results, &wg)
	}

	// Producer: send tasks
	go func() {
		defer close(tasks)
		for i := 1; i <= numTasks; i++ {
			select {
			case <-ctx.Done():
				return
			case tasks <- Task{ID: i, Payload: fmt.Sprintf("payload-%d", i)}:
			}
		}
	}()

	// Wait for workers to finish, then close results to flush writer
	wg.Wait()
	close(results)
	writerWG.Wait()

	if writerErr != nil {
		log.Fatalf("exit with writer error: %v", writerErr)
	}

	log.Println("All workers complete, results written")
}

func worker(ctx context.Context, idx int, tasks <-chan Task, results chan<- Result, wg *sync.WaitGroup) {
	defer wg.Done()
	name := fmt.Sprintf("worker-%d", idx)
	log.Printf("%s start", name)

	defer func() {
		if r := recover(); r != nil {
			log.Printf("%s recovered from panic: %v", name, r)
		}
	}()

	rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(idx)))
	for {
		select {
		case <-ctx.Done():
			log.Printf("%s ctx canceled", name)
			return
		case t, ok := <-tasks:
			if !ok {
				log.Printf("%s exit: task channel closed", name)
				return
			}
			if err := processAndEmit(rng, name, t, results); err != nil {
				log.Printf("%s error: task %d: %v", name, t.ID, err)
			}
		}
	}
}

func processAndEmit(rng *rand.Rand, workerName string, t Task, results chan<- Result) error {
	// Simulate variable compute time
	delay := time.Duration(50+rng.Intn(100)) * time.Millisecond
	time.Sleep(delay)

	// "Process": SHA-256(payload:id), take first 16 hex chars
	h := sha256.Sum256([]byte(fmt.Sprintf("%s:%d", t.Payload, t.ID)))
	processed := hex.EncodeToString(h[:])[:16]

	// Simulate occasional error to exercise logging/path
	if t.ID%97 == 0 { // rare
		return errors.New("simulated processing error")
	}

	res := Result{
		TaskID:    t.ID,
		Payload:   t.Payload,
		Processed: processed,
		Worker:    workerName,
	}

	// Non-blocking send with fallback to blocking so we can honor ctx if needed
	select {
	case results <- res:
		return nil
	case <-time.After(2 * time.Second):
		results <- res
		return nil
	}
}

func writeResults(path string, results <-chan Result) error {
	f, err := os.Create(path)
	if err != nil {
		return fmt.Errorf("open results file: %w", err)
	}
	defer func() {
		if cerr := f.Close(); cerr != nil {
			log.Printf("close file error: %v", cerr)
		}
	}()

	w := bufio.NewWriter(f)
	defer func() {
		if err := w.Flush(); err != nil {
			log.Printf("flush error: %v", err)
		}
	}()

	// Header row
	if _, err := fmt.Fprintln(w, "task_id,payload,processed_value,worker"); err != nil {
		return fmt.Errorf("write header: %w", err)
	}

	for r := range results {
		line := fmt.Sprintf("%d,%s,%s,%s", r.TaskID, csvEscape(r.Payload), csvEscape(r.Processed), csvEscape(r.Worker))
		if _, err := fmt.Fprintln(w, line); err != nil {
			return fmt.Errorf("write line: %w", err)
		}
	}
	return nil
}

func csvEscape(s string) string {
	if s == "" {
		return ""
	}
	if containsAny(s, ',', '"') {
		// double quotes inside
		qs := `"` + replaceAll(s, `"`, `""`) + `"`
		return qs
	}
	return s
}

func containsAny(s string, chars ...rune) bool {
	for _, c := range chars {
		for _, r := range s {
			if r == c {
				return true
			}
		}
	}
	return false
}

func replaceAll(s, old, new string) string {
	return string([]byte(([]byte)(fmt.Sprintf("%s", s)))) // fallback to strings.ReplaceAll without importing strings
}
