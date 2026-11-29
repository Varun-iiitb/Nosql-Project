package nasa.mr;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.SequenceFileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.SequenceFileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;

/**
 * All MapReduce jobs of the MapReduce pipeline.
 *
 *   transform (per batch)  ParseMapper                      map-only, raw text -> SequenceFile<LogRecord>
 *   batch statistics       StatsMapper / SumCombiner / StatsReducer
 *   Q1                     Q1Mapper / SumCombiner / Q1Reducer
 *   Q2  (2 chained jobs)   Q2PairMapper / SumCombiner / Q2PairReducer   -> (path, host) distinct pairs
 *                          identity / SumCombiner / Q2TopReducer (1 reducer, top-N per scope)
 *   Q3  (2 chained jobs)   Q3HostMapper / SumCombiner / Q3HostReducer   -> (date, hour, host)
 *                          identity / SumCombiner / Q3Reducer
 *
 * BATCH scope = the same jobs with batch_id as the first key part.
 * Query outputs are JSON lines (one result row per line) read by
 * etl/pipelines/mapreduce_pipeline.py.  The regexes, month table, error range
 * and N come from etl/spec.py through the job configuration (nasa.*).
 */
public final class Jobs {
    private Jobs() {
    }

    public enum Records { PARSED, MALFORMED }

    static final String BY_BATCH = "nasa.by.batch";

    // ======================================================================
    // transform: parse ONE batch (map-only job)
    // ======================================================================
    public static class ParseMapper extends Mapper<LongWritable, Text, NullWritable, LogRecord> {
        private Pattern line;
        private Pattern request;
        private List<String> months;
        private int batchId;
        private final LogRecord rec = new LogRecord();

        @Override
        protected void setup(Context ctx) {
            Configuration c = ctx.getConfiguration();
            line = Pattern.compile(c.get("nasa.line.regex"));
            request = Pattern.compile(c.get("nasa.request.regex"));
            months = Arrays.asList(c.get("nasa.months").split(","));
            batchId = c.getInt("nasa.batch.id", -1);
        }

        @Override
        protected void map(LongWritable offset, Text value, Context ctx) throws IOException, InterruptedException {
            String s = value.toString();
            rec.clear();
            rec.batchId = batchId;
            // LINE_REGEX groups: 1 host, 2 day, 3 month, 4 year, 5 hour, 6 min, 7 sec,
            //                    8 tz, 9 request, 10 status, 11 bytes
            Matcher m = line.matcher(s);
            int month = m.matches() ? months.indexOf(m.group(3)) : -1;
            if (month < 0) {                       // regex does not match or unknown month
                rec.malformed = true;
                rec.rawLine = s;
                ctx.getCounter(Records.MALFORMED).increment(1);
            } else {
                String mm = (month < 9 ? "0" : "") + (month + 1);
                rec.host = m.group(1);
                rec.logDate = m.group(4) + "-" + mm + "-" + m.group(2);
                rec.timestamp = rec.logDate + " " + m.group(5) + ":" + m.group(6) + ":" + m.group(7);
                rec.tzOffset = m.group(8);
                rec.logHour = Integer.parseInt(m.group(5));
                Matcher r = request.matcher(m.group(9));
                if (r.find()) {                    // no match -> method / path / protocol stay NULL
                    rec.httpMethod = r.group(1);
                    rec.resourcePath = r.group(2);
                    rec.protocolVersion = r.group(3);
                }
                rec.statusCode = Integer.parseInt(m.group(10));
                rec.bytes = "-".equals(m.group(11)) ? 0L : Long.parseLong(m.group(11));
                ctx.getCounter(Records.PARSED).increment(1);
            }
            ctx.write(NullWritable.get(), rec);
        }
    }

    // ======================================================================
    // shared combiner: component-wise sum of the counter vectors
    // ======================================================================
    public static class SumCombiner extends Reducer<TextTuple, LongTuple, TextTuple, LongTuple> {
        @Override
        protected void reduce(TextTuple key, Iterable<LongTuple> values, Context ctx)
                throws IOException, InterruptedException {
            ctx.write(key, LongTuple.sum(values));
        }
    }

    // ======================================================================
    // batch statistics: parsed / malformed count per batch, from the stored records
    // ======================================================================
    public static class StatsMapper extends Mapper<NullWritable, LogRecord, TextTuple, LongTuple> {
        @Override
        protected void map(NullWritable k, LogRecord r, Context ctx) throws IOException, InterruptedException {
            ctx.write(new TextTuple(String.valueOf(r.batchId)), LongTuple.of(r.malformed ? 0 : 1, r.malformed ? 1 : 0));
        }
    }

    public static class StatsReducer extends Reducer<TextTuple, LongTuple, NullWritable, Text> {
        @Override
        protected void reduce(TextTuple key, Iterable<LongTuple> values, Context ctx)
                throws IOException, InterruptedException {
            long[] s = LongTuple.sum(values).v;
            ctx.write(NullWritable.get(), new Text(new Json().num("batch_id", Long.parseLong(key.get(0)))
                    .num("parsed", s[0]).num("malformed", s[1]).end()));
        }
    }

    // ======================================================================
    // Q1 Daily Traffic Summary: (log_date, status_code) -> count, sum(bytes)
    // ======================================================================
    public static class Q1Mapper extends Mapper<NullWritable, LogRecord, TextTuple, LongTuple> {
        private boolean byBatch;

        @Override
        protected void setup(Context ctx) {
            byBatch = ctx.getConfiguration().getBoolean(BY_BATCH, false);
        }

        @Override
        protected void map(NullWritable k, LogRecord r, Context ctx) throws IOException, InterruptedException {
            if (r.malformed) {
                return;
            }
            String status = String.valueOf(r.statusCode);
            TextTuple key = byBatch ? new TextTuple(String.valueOf(r.batchId), r.logDate, status)
                                    : new TextTuple(r.logDate, status);
            ctx.write(key, LongTuple.of(1, r.bytes));
        }
    }

    public static class Q1Reducer extends Reducer<TextTuple, LongTuple, NullWritable, Text> {
        private boolean byBatch;

        @Override
        protected void setup(Context ctx) {
            byBatch = ctx.getConfiguration().getBoolean(BY_BATCH, false);
        }

        @Override
        protected void reduce(TextTuple key, Iterable<LongTuple> values, Context ctx)
                throws IOException, InterruptedException {
            long[] s = LongTuple.sum(values).v;
            int o = byBatch ? 1 : 0;
            Json j = new Json();
            if (byBatch) {
                j.num("batch_id", Long.parseLong(key.get(0)));
            }
            j.str("log_date", key.get(o)).num("status_code", Long.parseLong(key.get(o + 1)))
             .num("request_count", s[0]).num("total_bytes", s[1]);
            ctx.write(NullWritable.get(), new Text(j.end()));
        }
    }

    // ======================================================================
    // Q2 Top Requested Resources
    //   job 1: (path, host) -> count, bytes   => emits (path) -> count, bytes, 1
    //   job 2: (path) -> count, bytes, distinct hosts; single reducer keeps the top N
    // ======================================================================
    public static class Q2PairMapper extends Mapper<NullWritable, LogRecord, TextTuple, LongTuple> {
        private boolean byBatch;

        @Override
        protected void setup(Context ctx) {
            byBatch = ctx.getConfiguration().getBoolean(BY_BATCH, false);
        }

        @Override
        protected void map(NullWritable k, LogRecord r, Context ctx) throws IOException, InterruptedException {
            if (r.malformed || r.resourcePath == null) {
                return;
            }
            TextTuple key = byBatch ? new TextTuple(String.valueOf(r.batchId), r.resourcePath, r.host)
                                    : new TextTuple(r.resourcePath, r.host);
            ctx.write(key, LongTuple.of(1, r.bytes));
        }
    }

    public static class Q2PairReducer extends Reducer<TextTuple, LongTuple, TextTuple, LongTuple> {
        @Override
        protected void reduce(TextTuple key, Iterable<LongTuple> values, Context ctx)
                throws IOException, InterruptedException {
            long[] s = LongTuple.sum(values).v;
            ctx.write(key.dropLast(), LongTuple.of(s[0], s[1], 1));   // one distinct host
        }
    }

    /** Ordering of the top-N: request_count DESC, then resource_path ASC in UTF-8 byte order. */
    static final class Candidate {
        final String path;
        final byte[] pathBytes;
        final long count;
        final long bytes;
        final long hosts;

        Candidate(String path, long count, long bytes, long hosts) {
            this.path = path;
            this.pathBytes = path.getBytes(StandardCharsets.UTF_8);
            this.count = count;
            this.bytes = bytes;
            this.hosts = hosts;
        }
    }

    static final Comparator<Candidate> TOP_ORDER = new Comparator<Candidate>() {
        @Override
        public int compare(Candidate a, Candidate b) {
            int c = Long.compare(b.count, a.count);
            if (c != 0) {
                return c;
            }
            byte[] x = a.pathBytes;
            byte[] y = b.pathBytes;
            int n = Math.min(x.length, y.length);
            for (int i = 0; i < n; i++) {
                int d = (x[i] & 0xff) - (y[i] & 0xff);
                if (d != 0) {
                    return d;
                }
            }
            return Integer.compare(x.length, y.length);
        }
    };

    public static class Q2TopReducer extends Reducer<TextTuple, LongTuple, NullWritable, Text> {
        private boolean byBatch;
        private int topN;
        private final Map<Long, TreeSet<Candidate>> top = new TreeMap<Long, TreeSet<Candidate>>();

        @Override
        protected void setup(Context ctx) {
            byBatch = ctx.getConfiguration().getBoolean(BY_BATCH, false);
            topN = ctx.getConfiguration().getInt("nasa.top.n", 20);
        }

        @Override
        protected void reduce(TextTuple key, Iterable<LongTuple> values, Context ctx) {
            long[] s = LongTuple.sum(values).v;
            long batch = byBatch ? Long.parseLong(key.get(0)) : 0L;
            TreeSet<Candidate> set = top.get(batch);
            if (set == null) {
                set = new TreeSet<Candidate>(TOP_ORDER);
                top.put(batch, set);
            }
            set.add(new Candidate(key.get(key.size() - 1), s[0], s[1], s[2]));
            if (set.size() > topN) {
                set.pollLast();
            }
        }

        @Override
        protected void cleanup(Context ctx) throws IOException, InterruptedException {
            for (Map.Entry<Long, TreeSet<Candidate>> e : top.entrySet()) {
                int rank = 1;
                for (Candidate c : e.getValue()) {
                    Json j = new Json();
                    if (byBatch) {
                        j.num("batch_id", e.getKey());
                    }
                    j.num("rank", rank++).str("resource_path", c.path).num("request_count", c.count)
                     .num("total_bytes", c.bytes).num("distinct_host_count", c.hosts);
                    ctx.write(NullWritable.get(), new Text(j.end()));
                }
            }
        }
    }

    // ======================================================================
    // Q3 Hourly Error Analysis
    //   job 1: (date, hour, host) -> total, errors  => emits (date, hour) -> total, errors, host had errors
    //   job 2: (date, hour) -> sums, error_rate
    // ======================================================================
    public static class Q3HostMapper extends Mapper<NullWritable, LogRecord, TextTuple, LongTuple> {
        private boolean byBatch;
        private int errMin;
        private int errMax;

        @Override
        protected void setup(Context ctx) {
            Configuration c = ctx.getConfiguration();
            byBatch = c.getBoolean(BY_BATCH, false);
            errMin = c.getInt("nasa.err.min", 400);
            errMax = c.getInt("nasa.err.max", 599);
        }

        @Override
        protected void map(NullWritable k, LogRecord r, Context ctx) throws IOException, InterruptedException {
            if (r.malformed) {
                return;
            }
            long isError = (r.statusCode >= errMin && r.statusCode <= errMax) ? 1 : 0;
            String hour = String.valueOf(r.logHour);
            TextTuple key = byBatch ? new TextTuple(String.valueOf(r.batchId), r.logDate, hour, r.host)
                                    : new TextTuple(r.logDate, hour, r.host);
            ctx.write(key, LongTuple.of(1, isError));
        }
    }

    public static class Q3HostReducer extends Reducer<TextTuple, LongTuple, TextTuple, LongTuple> {
        @Override
        protected void reduce(TextTuple key, Iterable<LongTuple> values, Context ctx)
                throws IOException, InterruptedException {
            long[] s = LongTuple.sum(values).v;
            ctx.write(key.dropLast(), LongTuple.of(s[0], s[1], s[1] > 0 ? 1 : 0));
        }
    }

    public static class Q3Reducer extends Reducer<TextTuple, LongTuple, NullWritable, Text> {
        private boolean byBatch;

        @Override
        protected void setup(Context ctx) {
            byBatch = ctx.getConfiguration().getBoolean(BY_BATCH, false);
        }

        @Override
        protected void reduce(TextTuple key, Iterable<LongTuple> values, Context ctx)
                throws IOException, InterruptedException {
            long[] s = LongTuple.sum(values).v;      // total, errors, distinct error hosts
            int o = byBatch ? 1 : 0;
            Json j = new Json();
            if (byBatch) {
                j.num("batch_id", Long.parseLong(key.get(0)));
            }
            j.str("log_date", key.get(o)).num("log_hour", Long.parseLong(key.get(o + 1)))
             .num("error_request_count", s[1]).num("total_request_count", s[0])
             .dbl("error_rate", (double) s[1] / (double) s[0]).num("distinct_error_hosts", s[2]);
            ctx.write(NullWritable.get(), new Text(j.end()));
        }
    }

    // ======================================================================
    // job construction / submission (LocalJobRunner, local file system)
    // ======================================================================
    private static Job newJob(Configuration base, String name) throws IOException {
        Job job = Job.getInstance(new Configuration(base), name);
        job.setJarByClass(Jobs.class);
        return job;
    }

    private static void delete(Configuration conf, String path) throws IOException {
        FileSystem.getLocal(conf).delete(new Path(path), true);
    }

    private static void runJob(Job job) throws Exception {
        if (!job.waitForCompletion(false)) {
            throw new IOException("MapReduce job '" + job.getJobName() + "' failed: "
                    + job.getStatus().getFailureInfo());
        }
    }

    private static void recordsIn(Job job, String glob) throws IOException {
        job.setInputFormatClass(SequenceFileInputFormat.class);
        FileInputFormat.addInputPath(job, new Path(glob));
    }

    private static void jsonOut(Job job, String dir) {
        job.setOutputKeyClass(NullWritable.class);
        job.setOutputValueClass(Text.class);
        job.setOutputFormatClass(TextOutputFormat.class);
        FileOutputFormat.setOutputPath(job, new Path(dir));
    }

    private static void pairsOut(Job job, String dir) {
        job.setOutputKeyClass(TextTuple.class);
        job.setOutputValueClass(LongTuple.class);
        job.setOutputFormatClass(SequenceFileOutputFormat.class);
        FileOutputFormat.setOutputPath(job, new Path(dir));
    }

    private static void tupleShuffle(Job job) {
        job.setMapOutputKeyClass(TextTuple.class);
        job.setMapOutputValueClass(LongTuple.class);
        job.setCombinerClass(SumCombiner.class);
    }

    /** transform(): parses one batch file; returns {parsed, malformed} from the job counters. */
    static long[] parse(Configuration base, int batchId, String input, String output) throws Exception {
        delete(base, output);
        Job job = newJob(base, "parse batch " + batchId);
        job.getConfiguration().setInt("nasa.batch.id", batchId);
        job.setInputFormatClass(TextInputFormat.class);
        FileInputFormat.addInputPath(job, new Path(input));
        job.setMapperClass(ParseMapper.class);
        job.setNumReduceTasks(0);
        job.setOutputKeyClass(NullWritable.class);
        job.setOutputValueClass(LogRecord.class);
        job.setOutputFormatClass(SequenceFileOutputFormat.class);
        FileOutputFormat.setOutputPath(job, new Path(output));
        runJob(job);
        return new long[] {
            job.getCounters().findCounter(Records.PARSED).getValue(),
            job.getCounters().findCounter(Records.MALFORMED).getValue(),
        };
    }

    static void stats(Configuration base, String input, String output, int reducers) throws Exception {
        delete(base, output);
        Job job = newJob(base, "batch statistics");
        recordsIn(job, input);
        job.setMapperClass(StatsMapper.class);
        tupleShuffle(job);
        job.setReducerClass(StatsReducer.class);
        job.setNumReduceTasks(reducers);
        jsonOut(job, output);
        runJob(job);
    }

    static void query(Configuration base, String name, String scope, String input, String output,
                      String tmp, int reducers) throws Exception {
        boolean byBatch = "BATCH".equals(scope);
        if (!byBatch && !"RUN".equals(scope)) {
            throw new IllegalArgumentException("unknown scope " + scope);
        }
        delete(base, output);
        delete(base, tmp);
        String label = name + " " + scope;
        if ("q1_daily_traffic".equals(name)) {
            Job job = newJob(base, label);
            job.getConfiguration().setBoolean(BY_BATCH, byBatch);
            recordsIn(job, input);
            job.setMapperClass(Q1Mapper.class);
            tupleShuffle(job);
            job.setReducerClass(Q1Reducer.class);
            job.setNumReduceTasks(reducers);
            jsonOut(job, output);
            runJob(job);
        } else if ("q2_top_resources".equals(name)) {
            String pairs = tmp + "/path_host";
            Job j1 = newJob(base, label + " (1/2 distinct path-host pairs)");
            j1.getConfiguration().setBoolean(BY_BATCH, byBatch);
            recordsIn(j1, input);
            j1.setMapperClass(Q2PairMapper.class);
            tupleShuffle(j1);
            j1.setReducerClass(Q2PairReducer.class);
            j1.setNumReduceTasks(reducers);
            pairsOut(j1, pairs);
            runJob(j1);

            Job j2 = newJob(base, label + " (2/2 totals + top " + base.getInt("nasa.top.n", 20) + ")");
            j2.getConfiguration().setBoolean(BY_BATCH, byBatch);
            j2.setInputFormatClass(SequenceFileInputFormat.class);
            FileInputFormat.addInputPath(j2, new Path(pairs));
            j2.setMapperClass(Mapper.class);                 // identity
            tupleShuffle(j2);
            j2.setReducerClass(Q2TopReducer.class);
            j2.setNumReduceTasks(1);                         // the top N needs every path's total
            jsonOut(j2, output);
            runJob(j2);
        } else if ("q3_hourly_errors".equals(name)) {
            String hosts = tmp + "/hour_host";
            Job j1 = newJob(base, label + " (1/2 per-host counts)");
            j1.getConfiguration().setBoolean(BY_BATCH, byBatch);
            recordsIn(j1, input);
            j1.setMapperClass(Q3HostMapper.class);
            tupleShuffle(j1);
            j1.setReducerClass(Q3HostReducer.class);
            j1.setNumReduceTasks(reducers);
            pairsOut(j1, hosts);
            runJob(j1);

            Job j2 = newJob(base, label + " (2/2 hourly totals)");
            j2.getConfiguration().setBoolean(BY_BATCH, byBatch);
            j2.setInputFormatClass(SequenceFileInputFormat.class);
            FileInputFormat.addInputPath(j2, new Path(hosts));
            j2.setMapperClass(Mapper.class);                 // identity
            tupleShuffle(j2);
            j2.setReducerClass(Q3Reducer.class);
            j2.setNumReduceTasks(reducers);
            jsonOut(j2, output);
            runJob(j2);
        } else {
            throw new IllegalArgumentException("unknown query " + name);
        }
        delete(base, tmp);
    }
}
