package com.example.dps;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Thread-safe queue with explicit locking and conditions.
 * Supports graceful closure so workers can terminate safely.
 */
public final class TaskQueue {
    private final Deque<Task> deque = new ArrayDeque<>();
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition notEmpty = lock.newCondition();
    private boolean closed = false;

    /** Add a task; throws if queue is closed. */
    public void addTask(Task task) {
        lock.lock();
        try {
            if (closed) {
                throw new IllegalStateException("Queue is closed");
            }
            deque.addLast(task);
            notEmpty.signal();
        } finally {
            lock.unlock();
        }
    }

    /**
     * Retrieves a task, waiting if necessary.
     * Returns null only when the queue has been closed and drained.
     */
    public Task getTask() throws InterruptedException {
        lock.lock();
        try {
            while (deque.isEmpty() && !closed) {
                notEmpty.await();
            }
            if (deque.isEmpty() && closed) {
                return null; // signal shutdown
            }
            return deque.removeFirst();
        } finally {
            lock.unlock();
        }
    }

    /** Closes the queue; workers wake up and drain remainder, then exit. */
    public void close() {
        lock.lock();
        try {
            closed = true;
            notEmpty.signalAll();
        } finally {
            lock.unlock();
        }
    }
}
