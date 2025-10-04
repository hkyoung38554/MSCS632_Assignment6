package com.example.dps;

import java.io.BufferedWriter;
import java.io.FileWriter;
import java.io.IOException;
import java.util.concurrent.locks.ReentrantLock;
import java.util.logging.Level;
import java.util.logging.Logger;

/** Thread-safe writer for results. */
public final class ResultWriter implements AutoCloseable {
    private static final Logger LOG = Logger.getLogger(ResultWriter.class.getName());
    private final ReentrantLock lock = new ReentrantLock();
    private final BufferedWriter out;

    public ResultWriter(String path) throws IOException {
        this.out = new BufferedWriter(new FileWriter(path, false));
        // Header row for CSV
        writeLine("task_id,payload,processed_value,thread");
    }

    public void writeResult(int taskId, String payload, String processed, String threadName) {
        String line = String.format("%d,%s,%s,%s", taskId, escape(payload), escape(processed), escape(threadName));
        writeLine(line);
    }

    private void writeLine(String line) {
        lock.lock();
        try {
            out.write(line);
            out.newLine();
        } catch (IOException e) {
            LOG.log(Level.SEVERE, "Failed writing result line", e);
        } finally {
            lock.unlock();
        }
    }

    private static String escape(String s) {
        if (s == null) return "";
        if (s.contains(",") || s.contains("\"")) {
            return "\"" + s.replace("\"", "\"\"") + "\"";
        }
        return s;
    }

    @Override
    public void close() throws IOException {
        lock.lock();
        try {
            out.flush();
            out.close();
        } finally {
            lock.unlock();
        }
    }
}
