package com.example.dps;

import java.io.IOException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.logging.*;

public final class Main {
    private static final Logger LOG = Logger.getLogger(Main.class.getName());

    public static void main(String[] args) {
        configureLogging();

        int numWorkers = argOrDefault(args, 0, 4);
        int numTasks   = argOrDefault(args, 1, 50);
        String outFile = (args.length > 2) ? args[2] : "java_results.csv";

        LOG.info(() -> "Starting with workers=" + numWorkers + ", tasks=" + numTasks + ", out=" + outFile);

        TaskQueue queue = new TaskQueue();
        try (ResultWriter writer = new ResultWriter(outFile)) {
            ExecutorService pool = Executors.newFixedThreadPool(numWorkers);
            for (int i = 0; i < numWorkers; i++) {
                pool.submit(new Worker(queue, writer));
            }

            // Producer: enqueue tasks
            for (int i = 1; i <= numTasks; i++) {
                try {
                    queue.addTask(new Task(i, "payload-" + i));
                } catch (IllegalStateException ise) {
                    LOG.log(Level.SEVERE, "Queue closed while adding tasks", ise);
                    break;
                }
            }

            // Signal no more tasks
            queue.close();

            // Shutdown & await worker completion
            pool.shutdown();
            boolean finished = pool.awaitTermination(2, TimeUnit.MINUTES);
            if (!finished) {
                LOG.warning("Force shutdown due to timeout");
                pool.shutdownNow();
            }
            LOG.info("All workers finished");
        } catch (IOException ioe) {
            LOG.log(Level.SEVERE, "Failed to open results file", ioe);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            LOG.log(Level.SEVERE, "Interrupted while awaiting termination", ie);
        }
    }

    private static int argOrDefault(String[] args, int idx, int def) {
        try {
            return (args.length > idx) ? Integer.parseInt(args[idx]) : def;
        } catch (NumberFormatException nfe) {
            return def;
        }
    }

    /** Basic console logging with timestamps and thread names. */
    private static void configureLogging() {
        Logger root = Logger.getLogger("");
        for (Handler h : root.getHandlers()) {
            root.removeHandler(h);
        }
        ConsoleHandler ch = new ConsoleHandler();
        ch.setLevel(Level.INFO);
        ch.setFormatter(new Formatter() {
            @Override
            public String format(LogRecord r) {
                return String.format(
                    "%1$tF %1$tT [%2$s] %3$-7s %4$s - %5$s%n",
                    r.getMillis(),
                    Thread.currentThread().getName(),
                    r.getLevel().getName(),
                    r.getLoggerName(),
                    r.getMessage()
                );
            }
        });
        root.addHandler(ch);
        root.setLevel(Level.INFO);
    }
}
