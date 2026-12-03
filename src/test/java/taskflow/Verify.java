package taskflow;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

public final class Verify {
    public static void main(String[] args) throws Exception {
        Path directory = Files.createDirectories(Path.of(args[0]));
        Path input = Files.writeString(directory.resolve("orders.csv"),
                "\uFEFF" + OrderCsv.HEADER + "\n1,Books,0.10\n2,Books,0.20\n3,Games,4\n");
        Path invalid = Files.writeString(directory.resolve("invalid.csv"),
                OrderCsv.HEADER + "\n1,Games,4\n2,Books,broken\n");

        CountDownLatch running = new CountDownLatch(2);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch interrupted = new CountDownLatch(1);
        OrderCsv csv = new OrderCsv();
        JobQueue queue = new JobQueue(2, 1, directory, (source, staging, progress) -> {
            running.countDown();
            try {
                release.await();
            } catch (InterruptedException e) {
                interrupted.countDown();
                throw e;
            }
            csv.process(source, staging, progress);
        });

        JobQueue.Snapshot report;
        try (queue) {
            try {
                JobQueue.Job first = queue.submit(input);
                JobQueue.Job second = queue.submit(input);
                check(running.await(5, TimeUnit.SECONDS), "Two workers did not start");
                check(first.snapshot().status() == JobQueue.Status.RUNNING, "First job did not run");
                check(second.snapshot().status() == JobQueue.Status.RUNNING, "Second job did not run");
                check(!first.snapshot().worker().equals(second.snapshot().worker()), "Workers must be distinct");

                JobQueue.Job pending = queue.submit(input);
                check(pending.snapshot().status() == JobQueue.Status.QUEUED, "Expected queued job");
                expect(queue.submit(input), JobQueue.Status.REJECTED);
                check(pending.cancel(), "Pending job should be cancellable");
                expect(pending, JobQueue.Status.CANCELLED);
                JobQueue.Job replacement = queue.submit(invalid);

                check(first.cancel(), "Running job should be cancellable");
                check(interrupted.await(5, TimeUnit.SECONDS), "Worker did not receive interrupt");
                expect(first, JobQueue.Status.CANCELLED);
                release.countDown();

                report = expect(second, JobQueue.Status.SUCCEEDED);
                check(report.rows() == 3, "Incorrect progress");
                check(Files.readAllLines(report.report()).equals(List.of(
                        "category,order_count,total_amount", "Books,2,0.30", "Games,1,4.00")),
                        "Report has incorrect totals");
                check(!second.cancel(), "Completed job must remain completed");
                JobQueue.Snapshot failed = expect(replacement, JobQueue.Status.FAILED);
                check(failed.error().contains("Line 3") && failed.report() == null,
                        "Invalid CSV should identify the line and publish no report");
            } finally {
                release.countDown();
            }
        }

        try (var files = Files.list(report.report().getParent())) {
            check(files.toList().equals(List.of(report.report())),
                    "Only the completed job should leave a report");
        }
        expect(queue.submit(input), JobQueue.Status.REJECTED);
        System.out.println("PASS: parallel workers, queue overflow, queued and running cancellation, CSV reports, malformed data, shutdown.");
    }

    private static JobQueue.Snapshot expect(JobQueue.Job job, JobQueue.Status status) throws Exception {
        check(job.await(5, TimeUnit.SECONDS), "Job did not reach a terminal state");
        JobQueue.Snapshot snapshot = job.snapshot();
        check(snapshot.status() == status, "Expected " + status + " but got " + snapshot.status());
        return snapshot;
    }

    private static void check(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }
}
