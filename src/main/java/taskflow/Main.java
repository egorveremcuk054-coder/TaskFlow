package taskflow;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

public final class Main {
    private Main() {}

    public static void main(String[] args) throws IOException, InterruptedException {
        if (args.length == 0 || (args.length == 1 && args[0].equals("demo"))) {
            demo(Path.of("reports"));
        } else if (args.length == 2 && args[0].equals("demo")) {
            demo(Path.of(args[1]));
        } else if (args.length == 2 && args[0].equals("shell")) {
            shell(Path.of(args[1]));
        } else {
            System.err.println("Usage: java -jar taskflow.jar demo [output-dir] | shell <output-dir>");
            System.exit(2);
        }
    }

    private static void shell(Path output) throws IOException {
        try (JobQueue queue = new JobQueue(4, 8, output, new OrderCsv())) {
            Map<Long, JobQueue.Job> jobs = new LinkedHashMap<>();
            BufferedReader reader = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
            System.out.println("Commands: add <file.csv> | list | cancel <id> | quit");
            System.out.println("Quit waits for accepted jobs. A path may contain spaces.");
            for (;;) {
                System.out.print("taskflow> ");
                System.out.flush();
                String line = reader.readLine();
                if (line == null || line.strip().equals("quit")) {
                    break;
                }
                String[] parts = line.strip().split("\\s+", 2);
                try {
                    switch (parts[0]) {
                        case "add" -> {
                            if (parts.length != 2) {
                                throw new IllegalArgumentException("Expected a file path.");
                            }
                            JobQueue.Job job = queue.submit(Path.of(parts[1]));
                            JobQueue.Snapshot snapshot = job.snapshot();
                            jobs.put(snapshot.id(), job);
                            print(snapshot);
                        }
                        case "list" -> jobs.values().forEach(job -> print(job.snapshot()));
                        case "cancel" -> cancel(jobs, parts);
                        case "" -> { }
                        default -> System.out.println("Unknown command.");
                    }
                } catch (IllegalArgumentException e) {
                    System.out.println(e.getMessage());
                }
            }
            System.out.println("Finishing accepted jobs...");
        }
    }

    private static void cancel(Map<Long, JobQueue.Job> jobs, String[] parts) {
        if (parts.length != 2) {
            throw new IllegalArgumentException("Expected a job ID.");
        }
        JobQueue.Job job = jobs.get(Long.parseLong(parts[1]));
        if (job == null) {
            System.out.println("No such job.");
        } else {
            job.cancel();
            print(job.snapshot());
        }
    }

    private static void demo(Path output) throws IOException, InterruptedException {
        Files.createDirectories(output);
        Path inputs = JobQueue.createRunDirectory(output, "demo-inputs");
        Path first = Files.writeString(inputs.resolve("orders-a.csv"),
                OrderCsv.HEADER + "\n1,Books,19.90\n2,Books,5.10\n3,Games,40.00\n");
        Path second = Files.writeString(inputs.resolve("orders-b.csv"),
                OrderCsv.HEADER + "\n4,Games,7.50\n5,Books,12.00\n");
        Path bad = Files.writeString(inputs.resolve("bad-orders.csv"),
                OrderCsv.HEADER + "\n6,Books,wrong\n");
        CountDownLatch started = new CountDownLatch(2);
        CountDownLatch release = new CountDownLatch(1);
        OrderCsv processor = new OrderCsv();

        try (JobQueue queue = new JobQueue(2, 1, output, (input, staging, progress) -> {
            started.countDown();
            release.await();
            processor.process(input, staging, progress);
        })) {
            JobQueue.Job a = queue.submit(first);
            JobQueue.Job b = queue.submit(second);
            try {
                if (!started.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Demo workers did not start.");
                }
                JobQueue.Job pending = queue.submit(first);
                JobQueue.Job rejected = queue.submit(second);
                for (JobQueue.Job job : new JobQueue.Job[] {a, b, pending, rejected}) {
                    print(job.snapshot());
                }
                pending.cancel();
                print(pending.snapshot());
            } finally {
                release.countDown();
            }
            JobQueue.Job invalid = queue.submit(bad);
            for (JobQueue.Job job : new JobQueue.Job[] {a, b, invalid}) {
                if (!job.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Demo job did not finish.");
                }
                print(job.snapshot());
            }
        }
    }

    private static void print(JobQueue.Snapshot job) {
        String worker = job.worker() == null ? "" : " | " + job.worker();
        String result = job.report() == null ? "" : " | " + job.report();
        String error = job.error() == null ? "" : " | " + job.error();
        System.out.printf("#%d %-9s | %s | rows: %d%s%s%s%n",
                job.id(), job.status(), job.input().getFileName(), job.rows(), worker, result, error);
    }
}
