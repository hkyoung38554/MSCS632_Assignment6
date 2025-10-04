# Assignment 6: Multi-threaded Data Processing System

A cross-language data processing system that simulates multiple worker threads processing tasks in parallel.  
Implemented in **Java** (locks + condition variables) and **Go** (goroutines + channels), with robust logging, safe shutdown, and CSV output.

## Repository Layout

```
java-dps/
  src/com/example/dps/Main.java
  src/com/example/dps/Task.java
  src/com/example/dps/TaskQueue.java
  src/com/example/dps/ResultWriter.java
  src/com/example/dps/Worker.java

go-dps/
  main.go

README.md
Assignment6_Haeri Kyoung.pages
Assignment6_Haeri Kyoung.pdf
```

---

## Quick Start

### Java

**Requirements:** JDK 17+ recommended.

```bash
# From repository root
cd java-dps

# Compile
javac -d out $(find src -name "*.java")

# Run: java <workers> <tasks> <output_csv>
java -cp out com.example.dps.Main 6 100 java_results.csv

# Verify the output
head -n 10 java_results.csv
```

**What you should see (example):**
```
task_id,payload,processed_value,thread
1,payload-1,2C0B3E2CF7B2253F,pool-1-thread-1
2,payload-2,6FBECEB9F49E5C6E,pool-1-thread-3
...
```

### Go

**Requirements:** Go 1.20+.

```bash
# From repository root
cd go-dps

# Initialize module once per machine/repo
go mod init go-dps

# Fetch toolchain sums (good hygiene)
go mod tidy

# Run: go run . <workers> <tasks> <output_csv>
go run . 6 100 go_results.csv

# Verify the output
head -n 10 go_results.csv
```

**Optional:** Build a binary.

```bash
go build -o dps
./dps 6 100 go_results.csv
```

---

## How It Works

### Java (Lock-Based Concurrency)
- `TaskQueue`  
  Custom thread-safe queue using `ReentrantLock` and `Condition`.  
  Methods: `addTask(Task)`, `getTask()`, and `close()` for graceful shutdown.
- `Worker`  
  Implements `Runnable`. Each worker:
  1) Pulls a task via `getTask()` (blocking)  
  2) Simulates work with `Thread.sleep()` and computes SHA-256 digest  
  3) Writes a CSV row through `ResultWriter`
- `ResultWriter`  
  Thread-safe file writer protected by a `ReentrantLock` to serialize writes.
- `Main`  
  Uses `ExecutorService` (fixed pool) to run workers, produces tasks, closes the queue, and waits for termination.

**Error Handling & Logging**
- Surrounds I/O with `try/catch` and logs with `java.util.logging`.
- Catches `InterruptedException` and restores interrupt status.
- Clean shutdown on queue close; workers exit when `getTask()` returns `null`.

### Go (CSP: Goroutines + Channels)
- `tasks chan Task`  
  Channel acts as a safe, concurrent queue.
- Worker goroutines  
  Each worker reads from `tasks`, processes payload, emits to `results`.
- Writer goroutine  
  Reads from `results` and writes CSV. On write failure, cancels context to stop workers.
- `context.Context`  
  Used to cancel workers if the writer fails unexpectedly.
- `WaitGroup`  
  Ensures workers finish before closing `results`, allowing the writer to flush and exit.

**Error Handling & Logging**
- Explicit error returns checked at each boundary.  
- `defer` to flush and close files.  
- Panic safety: worker goroutine recovers and logs.

---

## Configuration

Both apps accept the same CLI parameters:

```
<workers> <tasks> <output_csv>
```

Examples:
- Java: `java -cp out com.example.dps.Main 8 200 java_results.csv`
- Go: `go run . 8 200 go_results.csv`

---

## Sample Outputs

Both implementations produce a CSV like:

```
task_id,payload,processed_value,worker|thread
1,payload-1,2C0B3E2CF7B2253F,worker-0
2,payload-2,6FBECEB9F49E5C6E,worker-1
...
```

- `processed_value` is the first 16 hex chars of a SHA-256 over `payload:id`.
- Column 4 records the worker identity (Java thread name or Go worker name).