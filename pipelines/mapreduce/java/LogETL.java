import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class LogETL {
    private static final Pattern LOG_PATTERN = Pattern.compile(
        "^(\\S+) \\S+ \\S+ \\[([^\\]]+)\\] \"([^\"]*)\" (\\d{3})(?: (\\S+))?$"
    );

    private static class ParsedRecord {
        boolean valid;
        String host;
        String logDate;
        int logHour;
        String resourcePath;
        int statusCode;
        long bytesTransferred;
    }

    private static class ResourceStats {
        long requestCount;
        long totalBytes;
        HashSet<String> hosts = new HashSet<String>();
    }

    private static ParsedRecord parseLine(String line) {
        ParsedRecord record = new ParsedRecord();
        Matcher matcher = LOG_PATTERN.matcher(line);
        if (!matcher.matches()) {
            record.valid = false;
            return record;
        }

        String request = matcher.group(3);
        String bytesRaw = matcher.group(5);
        String[] requestParts = request.trim().split("\\s+");

        if (requestParts.length < 2 || requestParts.length > 3) {
            record.valid = false;
            return record;
        }

        String timestampRaw = matcher.group(2);
        if (timestampRaw.length() < 14) {
            record.valid = false;
            return record;
        }

        try {
            record.host = matcher.group(1);
            record.logDate = timestampRaw.substring(0, 11);
            record.logHour = Integer.parseInt(timestampRaw.substring(12, 14));
            record.resourcePath = requestParts[1];
            record.statusCode = Integer.parseInt(matcher.group(4));
            if (bytesRaw == null || bytesRaw.length() == 0 || bytesRaw.equals("-")) {
                record.bytesTransferred = 0L;
            } else if (bytesRaw.matches("\\d+")) {
                record.bytesTransferred = Long.parseLong(bytesRaw);
            } else {
                record.valid = false;
                return record;
            }
        } catch (RuntimeException exc) {
            record.valid = false;
            return record;
        }

        record.valid = true;
        return record;
    }

    private static String batchIdForPath(Path path) {
        String name = path.getName();
        if (name.contains("Jul")) {
            return "1";
        }
        if (name.contains("Aug")) {
            return "2";
        }
        return "0";
    }

    public static class BatchStatsMapper extends Mapper<LongWritable, Text, Text, Text> {
        private String batchId;

        protected void setup(Context context) {
            FileSplit split = (FileSplit) context.getInputSplit();
            batchId = batchIdForPath(split.getPath());
        }

        protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {
            ParsedRecord record = parseLine(value.toString());
            context.write(new Text(batchId), new Text("1\t" + (record.valid ? "0" : "1")));
        }
    }

    public static class BatchStatsReducer extends Reducer<Text, Text, Text, Text> {
        protected void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {
            long recordCount = 0L;
            long malformedCount = 0L;
            for (Text value : values) {
                String[] parts = value.toString().split("\t");
                recordCount += Long.parseLong(parts[0]);
                malformedCount += Long.parseLong(parts[1]);
            }
            context.write(key, new Text(recordCount + "\t" + malformedCount));
        }
    }

    public static class DailyMapper extends Mapper<LongWritable, Text, Text, Text> {
        private String batchId;
        private String scope;

        protected void setup(Context context) {
            FileSplit split = (FileSplit) context.getInputSplit();
            batchId = batchIdForPath(split.getPath());
            scope = context.getConfiguration().get("logetl.scope", "batch");
        }

        protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {
            ParsedRecord record = parseLine(value.toString());
            if (!record.valid) {
                return;
            }
            String outKey;
            if ("batch".equals(scope)) {
                outKey = batchId + "\t" + record.logDate + "\t" + record.statusCode;
            } else {
                outKey = record.logDate + "\t" + record.statusCode;
            }
            context.write(new Text(outKey), new Text("1\t" + record.bytesTransferred));
        }
    }

    public static class DailyReducer extends Reducer<Text, Text, Text, Text> {
        protected void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {
            long requestCount = 0L;
            long totalBytes = 0L;
            for (Text value : values) {
                String[] parts = value.toString().split("\t");
                requestCount += Long.parseLong(parts[0]);
                totalBytes += Long.parseLong(parts[1]);
            }
            context.write(key, new Text(requestCount + "\t" + totalBytes));
        }
    }

    public static class TopResourceMapper extends Mapper<LongWritable, Text, Text, Text> {
        private String batchId;
        private String scope;

        protected void setup(Context context) {
            FileSplit split = (FileSplit) context.getInputSplit();
            batchId = batchIdForPath(split.getPath());
            scope = context.getConfiguration().get("logetl.scope", "batch");
        }

        protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {
            ParsedRecord record = parseLine(value.toString());
            if (!record.valid) {
                return;
            }
            String outKey = "batch".equals(scope) ? batchId : "0";
            context.write(
                new Text(outKey),
                new Text(record.resourcePath + "\t" + record.bytesTransferred + "\t" + record.host)
            );
        }
    }

    public static class TopResourceReducer extends Reducer<Text, Text, Text, Text> {
        protected void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {
            HashMap<String, ResourceStats> statsByResource = new HashMap<String, ResourceStats>();

            for (Text value : values) {
                String[] parts = value.toString().split("\t", 3);
                if (parts.length < 3) {
                    continue;
                }
                ResourceStats stats = statsByResource.get(parts[0]);
                if (stats == null) {
                    stats = new ResourceStats();
                    statsByResource.put(parts[0], stats);
                }
                stats.requestCount += 1L;
                stats.totalBytes += Long.parseLong(parts[1]);
                stats.hosts.add(parts[2]);
            }

            List<Map.Entry<String, ResourceStats>> rows =
                new ArrayList<Map.Entry<String, ResourceStats>>(statsByResource.entrySet());
            rows.sort((left, right) -> {
                int countCompare = Long.compare(
                    right.getValue().requestCount,
                    left.getValue().requestCount
                );
                if (countCompare != 0) {
                    return countCompare;
                }
                return left.getKey().compareTo(right.getKey());
            });

            boolean batchScope = !"0".equals(key.toString());
            int limit = Math.min(20, rows.size());
            for (int index = 0; index < limit; index++) {
                Map.Entry<String, ResourceStats> row = rows.get(index);
                ResourceStats stats = row.getValue();
                Text value = new Text(
                    stats.requestCount + "\t" + stats.totalBytes + "\t" + stats.hosts.size()
                );
                if (batchScope) {
                    context.write(
                        key,
                        new Text(row.getKey() + "\t" + value.toString())
                    );
                } else {
                    context.write(new Text(row.getKey()), value);
                }
            }
        }
    }

    public static class HourlyMapper extends Mapper<LongWritable, Text, Text, Text> {
        private String batchId;
        private String scope;

        protected void setup(Context context) {
            FileSplit split = (FileSplit) context.getInputSplit();
            batchId = batchIdForPath(split.getPath());
            scope = context.getConfiguration().get("logetl.scope", "batch");
        }

        protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {
            ParsedRecord record = parseLine(value.toString());
            if (!record.valid) {
                return;
            }

            String outKey;
            if ("batch".equals(scope)) {
                outKey = batchId + "\t" + record.logDate + "\t" + record.logHour;
            } else {
                outKey = record.logDate + "\t" + record.logHour;
            }

            boolean isError = record.statusCode >= 400 && record.statusCode <= 599;
            String errorHost = isError ? record.host : "";
            context.write(new Text(outKey), new Text((isError ? "1" : "0") + "\t1\t" + errorHost));
        }
    }

    public static class HourlyReducer extends Reducer<Text, Text, Text, Text> {
        protected void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {
            long errorCount = 0L;
            long totalCount = 0L;
            HashSet<String> errorHosts = new HashSet<String>();

            for (Text value : values) {
                String[] parts = value.toString().split("\t", -1);
                long isError = Long.parseLong(parts[0]);
                errorCount += isError;
                totalCount += Long.parseLong(parts[1]);
                if (isError == 1L && parts.length > 2 && parts[2].length() > 0) {
                    errorHosts.add(parts[2]);
                }
            }

            double errorRate = totalCount == 0L ? 0.0 : ((double) errorCount / (double) totalCount);
            context.write(
                key,
                new Text(errorCount + "\t" + totalCount + "\t" + errorRate + "\t" + errorHosts.size())
            );
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 5) {
            System.err.println(
                "Usage: LogETL <batches|daily|resources|hourly> <batch|final> "
                    + "<july_input> <aug_input> <output>"
            );
            System.exit(2);
        }

        String query = args[0];
        String scope = args[1];

        Configuration conf = new Configuration();
        conf.set("mapreduce.framework.name", "local");
        conf.set("fs.defaultFS", "file:///");
        conf.set("mapreduce.cluster.local.dir", "/tmp/logetl-hadoop-local");
        conf.set("logetl.scope", scope);

        Job job = Job.getInstance(conf, "LogETL " + query + " " + scope);
        job.setJarByClass(LogETL.class);
        job.setNumReduceTasks(1);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        if ("batches".equals(query)) {
            job.setMapperClass(BatchStatsMapper.class);
            job.setReducerClass(BatchStatsReducer.class);
        } else if ("daily".equals(query)) {
            job.setMapperClass(DailyMapper.class);
            job.setReducerClass(DailyReducer.class);
        } else if ("resources".equals(query)) {
            job.setMapperClass(TopResourceMapper.class);
            job.setReducerClass(TopResourceReducer.class);
        } else if ("hourly".equals(query)) {
            job.setMapperClass(HourlyMapper.class);
            job.setReducerClass(HourlyReducer.class);
        } else {
            System.err.println("Unknown query: " + query);
            System.exit(2);
        }

        FileInputFormat.addInputPath(job, new Path(args[2]));
        FileInputFormat.addInputPath(job, new Path(args[3]));
        FileOutputFormat.setOutputPath(job, new Path(args[4]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
