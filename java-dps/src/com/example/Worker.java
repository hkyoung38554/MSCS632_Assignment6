package com.example.dps;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Random;
import java.util.logging.Level;
import java.util.logging.Logger;

/** Worker that consumes tasks, simulates work, and emits a result. */
public final class Worker implements Runnable {
    private static final Logger LOG = Logger.getLogger(Worker.class.getName());

    private final TaskQueue queue;
    private final ResultWriter writer;
    private final Random rng = new Random();

    public Worker(TaskQueue queue, ResultWriter writer) {
        this.queue = queue;
        this.writer = writer;
    }

    @Override
    public void run() {
        final String thread = Thread.currentThread().getName();
        LOG.info(() -> "Worker start: " + thread);
        try {
            while (true) {
                Task task = queue.getTask(); // may block; null means shutdown
                if (task == null) {
                    LOG.info(() -> "Worker exit (queue closed and drained): " + thread);
                    break;
                }
                try {
                    // Simulate CPU work: compute SHA-256 of payload + id; add jitter delay
                    String processed = process(task);
                    writer.writeResult(task.getId(), task.getPayload(), processed, thread);
                } catch (Exception ex) {
                    LOG.log(Level.SEVERE, "Error processing task " + task.getId() + " on " + thread, ex);
                }
            }
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            LOG.log(Level.WARNING, "Worker interrupted: " + thread, ie);
        } catch (Exception e) {
            LOG.log(Level.SEVERE, "Worker failed: " + thread, e);
        } finally {
            LOG.info(() -> "Worker complete: " + thread);
        }
    }

    private String process(Task t) throws Exception {
        // Simulate variable latency
        try {
            Thread.sleep(50 + rng.nextInt(100));
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw ie;
        }
        MessageDigest md = MessageDigest.getInstance("SHA-256");
        byte[] digest = md.digest((t.getPayload() + ":" + t.getId()).getBytes(StandardCharsets.UTF_8));
        return HexFormat.of().withUpperCase().formatHex(digest).substring(0, 16);
    }
}
