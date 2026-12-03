package taskflow;

import java.io.IOException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongConsumer;

import static java.nio.file.StandardCopyOption.ATOMIC_MOVE;

public final class JobQueue implements AutoCloseable {
    public enum Status { QUEUED, RUNNING, SUCCEEDED, FAILED, CANCELLED, REJECTED }

    public record Snapshot(long id, Path input, Status status, long rows, String worker,
                           Path report, String error) {}

    @FunctionalInterface
    public interface Processor {
        void process(Path input, Path staging, LongConsumer progress)
                throws IOException, InterruptedException;
    }

    private final ThreadPoolExecutor pool;
    private final AtomicLong ids = new AtomicLong();
    private final Path reportDir;
    private final Processor processor;

    public JobQueue(int workers, int capacity, Path outputDir, Processor processor) throws IOException {
        if (workers < 1 || capacity < 1) {
            throw new IllegalArgumentException("The pool and queue must have positive sizes.");
        }
        Files.createDirectories(outputDir);
        reportDir = createRunDirectory(outputDir.toAbsolutePath(), "run");
        this.processor = processor;
        AtomicInteger threads = new AtomicInteger();
        pool = new ThreadPoolExecutor(workers, workers, 0, TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(capacity),
                action -> new Thread(action, "taskflow-worker-" + threads.incrementAndGet()),
                new ThreadPoolExecutor.AbortPolicy());
    }

    static Path createRunDirectory(Path root, String prefix) throws IOException {
        long timestamp = System.currentTimeMillis();
        for (int attempt = 0; ; attempt++) {
            Path directory = root.resolve(prefix + "-" + timestamp + "-" + attempt);
            try {
                return Files.createDirectory(directory);
            } catch (FileAlreadyExistsException e) {
                // A concurrent run reserved this suffix. Try the next one.
            }
        }
    }

    public Job submit(Path input) {
        Job job = new Job(ids.incrementAndGet(), input);
        try {
            pool.execute(job.task);
        } catch (RejectedExecutionException e) {
            synchronized (job) {
                job.finish(Status.REJECTED, pool.isShutdown() ? "Queue closed." : "Queue full.");
            }
        }
        return job;
    }

    @Override
    public void close() {
        pool.shutdown();
        try {
            if (!pool.awaitTermination(30, TimeUnit.SECONDS)) {
                stopNow();
                if (!pool.awaitTermination(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Workers did not stop after interruption.");
                }
            }
        } catch (InterruptedException e) {
            stopNow();
            Thread.currentThread().interrupt();
        }
    }

    private void stopNow() {
        for (Runnable pending : pool.shutdownNow()) {
            ((JobTask) pending).job.cancel();
        }
    }

    private record JobTask(Job job) implements Runnable {
        @Override
        public void run() {
            job.execute();
        }
    }

    public final class Job {
        private final long id;
        private final Path input;
        private final JobTask task = new JobTask(this);
        private final CountDownLatch done = new CountDownLatch(1);
        private Status status = Status.QUEUED;
        private long rows;
        private Thread worker;
        private String workerName;
        private Path report;
        private String error;

        private Job(long id, Path input) {
            this.id = id;
            this.input = input;
        }

        public synchronized Snapshot snapshot() {
            return new Snapshot(id, input, status, rows, workerName, report, error);
        }

        public boolean await(long timeout, TimeUnit unit) throws InterruptedException {
            return done.await(timeout, unit);
        }

        public synchronized boolean cancel() {
            if (status == Status.QUEUED) {
                pool.remove(task);
            } else if (status == Status.RUNNING) {
                worker.interrupt();
            } else {
                return false;
            }
            finish(Status.CANCELLED, null);
            return true;
        }

        private void execute() {
            synchronized (this) {
                if (status != Status.QUEUED) {
                    return;
                }
                worker = Thread.currentThread();
                workerName = worker.getName();
                status = Status.RUNNING;
            }
            Path staging = reportDir.resolve("job-" + id + ".tmp");
            try {
                processor.process(input, staging, this::updateProgress);
                publish(staging);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                failIfRunning(Status.CANCELLED, null);
            } catch (IOException | RuntimeException e) {
                failIfRunning(Thread.currentThread().isInterrupted() ? Status.CANCELLED : Status.FAILED,
                        e.getMessage() == null ? e.getClass().getSimpleName() : e.getMessage());
            } finally {
                synchronized (this) {
                    worker = null;
                }
                try {
                    Files.deleteIfExists(staging);
                } catch (IOException e) {
                    System.err.println("Could not remove temporary file: " + staging);
                }
            }
        }

        private synchronized void updateProgress(long count) {
            if (status == Status.RUNNING) {
                rows = count;
            }
        }

        // Cancellation and publication both hold this lock, so only one can win.
        private synchronized void publish(Path staging) throws IOException, InterruptedException {
            if (status != Status.RUNNING) {
                return;
            }
            if (Thread.currentThread().isInterrupted()) {
                throw new InterruptedException();
            }
            Path target = reportDir.resolve("job-" + id + "-report.csv");
            Files.move(staging, target, ATOMIC_MOVE);
            report = target;
            finish(Status.SUCCEEDED, null);
        }

        private synchronized void failIfRunning(Status next, String message) {
            if (status == Status.RUNNING) {
                finish(next, message);
            }
        }

        private void finish(Status next, String message) {
            status = next;
            error = message;
            done.countDown();
        }
    }
}
