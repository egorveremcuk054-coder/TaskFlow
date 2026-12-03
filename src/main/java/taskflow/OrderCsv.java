package taskflow;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.LongConsumer;
import java.util.regex.Pattern;

public final class OrderCsv implements JobQueue.Processor {
    public static final String HEADER = "order_id,category,amount";
    private static final Pattern ORDER_ID = Pattern.compile("[A-Za-z0-9_-]{1,64}");
    private static final Pattern CATEGORY = Pattern.compile("[\\p{L}\\p{N}][\\p{L}\\p{N} _-]{0,59}");
    private static final Pattern AMOUNT = Pattern.compile("[0-9]{1,14}(\\.[0-9]{1,2})?");

    private record Summary(long count, BigDecimal total) {
        Summary add(BigDecimal amount) {
            return new Summary(count + 1, total.add(amount));
        }
    }

    @Override
    public void process(Path input, Path staging, LongConsumer progress)
            throws IOException, InterruptedException {
        Map<String, Summary> totals = new TreeMap<>();
        long rows = 0;
        try (BufferedReader reader = Files.newBufferedReader(input)) {
            String header = reader.readLine();
            if (header != null && header.startsWith("\uFEFF")) {
                header = header.substring(1);
            }
            if (!HEADER.equals(header)) {
                throw new IOException("Line 1: expected header " + HEADER);
            }
            for (String line; (line = reader.readLine()) != null;) {
                checkInterrupted();
                String[] columns = line.split(",", -1);
                if (columns.length != 3 || !ORDER_ID.matcher(columns[0]).matches()
                        || !CATEGORY.matcher(columns[1]).matches() || !AMOUNT.matcher(columns[2]).matches()) {
                    throw new IOException("Line " + (rows + 2) + ": invalid order ID, category or amount.");
                }
                String category = columns[1];
                BigDecimal amount = new BigDecimal(columns[2]).setScale(2);
                totals.compute(category, (key, previous) ->
                        previous == null ? new Summary(1, amount) : previous.add(amount));
                progress.accept(++rows);
            }
        }
        try (BufferedWriter writer = Files.newBufferedWriter(staging)) {
            writer.write("category,order_count,total_amount");
            writer.newLine();
            for (var entry : totals.entrySet()) {
                checkInterrupted();
                Summary summary = entry.getValue();
                writer.write(entry.getKey() + "," + summary.count() + "," + summary.total().toPlainString());
                writer.newLine();
            }
        }
    }

    private static void checkInterrupted() throws InterruptedException {
        if (Thread.currentThread().isInterrupted()) {
            throw new InterruptedException();
        }
    }
}
