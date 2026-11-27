package logetl;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.TreeSet;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.io.WritableComparable;
import org.apache.hadoop.io.WritableComparator;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Partitioner;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.MultipleOutputs;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * MapReduce pipeline of the log-analytics ETL tool.
 *
 *   parse <rawDir> <parsedDir>            per batch: raw lines -> structured records (+ malformed side file)
 *   q1    <parsedGlob> <outDir>           Daily Traffic Summary
 *   q2    <parsedGlob> <tmpDir> <outDir>  Top Requested Resources (two jobs)
 *   q3    <parsedGlob> <outDir>           Hourly Error Analysis
 */
public class Main extends Configured implements Tool {
    static final char SEP = LogParser.SEP;
    static final int TOP_N = 20;

    // ------------------------------------------------------------------ parse (map-only)
    public static class ParseMapper extends Mapper<LongWritable, Text, NullWritable, Text> {
        private LogParser parser;
        private MultipleOutputs<NullWritable, Text> side;
        private final Text out = new Text();

        @Override
        protected void setup(Context ctx) {
            parser = new LogParser(ctx.getConfiguration());
            side = new MultipleOutputs<>(ctx);
        }

        @Override
        protected void map(LongWritable key, Text value, Context ctx) throws IOException, InterruptedException {
            ctx.getCounter("logetl", "RECORDS").increment(1);
            String rec = parser.parse(value.toString());
            if (rec == null) {                       // malformed: counted and kept, never dropped silently
                ctx.getCounter("logetl", "MALFORMED").increment(1);
                side.write("malformed", NullWritable.get(), value);
            } else {
                out.set(rec);
                ctx.write(NullWritable.get(), out);
            }
        }

        @Override
        protected void cleanup(Context ctx) throws IOException, InterruptedException {
            side.close();
        }
    }

    // ------------------------------------------------------------------ shared pieces
    /** Sums values of the form "a\tb" component-wise; used as combiner and as Q1 reducer. */
    public static class SumReducer extends Reducer<Text, Text, Text, Text> {
        private final Text out = new Text();

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context ctx) throws IOException, InterruptedException {
            long a = 0, b = 0;
            for (Text v : values) {
                String s = v.toString();
                int t = s.indexOf('\t');
                a += Long.parseLong(s.substring(0, t));
                b += Long.parseLong(s.substring(t + 1));
            }
            out.set(a + "\t" + b);
            ctx.write(key, out);
        }
    }

    /** Binary order of the UTF-8 bytes = order of the code points (String.compareTo would put
     *  supplementary characters before U+E000..U+FFFF). */
    static int compareCodePoints(String a, String b) {
        int n = Math.min(a.length(), b.length());
        for (int i = 0; i < n; i++) {
            char x = a.charAt(i), y = b.charAt(i);
            if (x != y) {
                if (x >= 0xD800 && y >= 0xD800) {
                    x += x >= 0xE000 ? -0x800 : 0x2000;
                    y += y >= 0xE000 ? -0x800 : 0x2000;
                }
                return x - y;
            }
        }
        return a.length() - b.length();
    }

    static String prefix(String key) {
        return key.substring(0, key.lastIndexOf(SEP));
    }

    static String suffix(String key) {
        return key.substring(key.lastIndexOf(SEP) + 1);
    }

    /** Sort order of composite keys: by group part, then by secondary part. */
    public static class KeySortComparator extends WritableComparator {
        protected KeySortComparator() {
            super(Text.class, true);
        }

        @Override
        @SuppressWarnings("rawtypes")
        public int compare(WritableComparable a, WritableComparable b) {
            String x = a.toString(), y = b.toString();
            int c = prefix(x).compareTo(prefix(y));
            return c != 0 ? c : suffix(x).compareTo(suffix(y));
        }
    }

    /** Keys are "group SEP secondary": partition and group on the group part only (secondary sort). */
    public static class PrefixPartitioner extends Partitioner<Text, Text> {
        @Override
        public int getPartition(Text key, Text value, int n) {
            return (prefix(key.toString()).hashCode() & Integer.MAX_VALUE) % n;
        }
    }

    public static class PrefixGroupingComparator extends WritableComparator {
        protected PrefixGroupingComparator() {
            super(Text.class, true);
        }

        @Override
        @SuppressWarnings("rawtypes")
        public int compare(WritableComparable a, WritableComparable b) {
            return prefix(a.toString()).compareTo(prefix(b.toString()));
        }
    }

    // ------------------------------------------------------------------ Q1
    public static class Q1Mapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text k = new Text(), v = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context ctx) throws IOException, InterruptedException {
            String[] f = LogParser.fields(value.toString());
            k.set(f[LogParser.LOG_DATE] + "\t" + f[LogParser.STATUS]);
            v.set("1\t" + f[LogParser.BYTES]);
            ctx.write(k, v);
        }
    }

    // ------------------------------------------------------------------ Q2
    public static class Q2Mapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text k = new Text(), v = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context ctx) throws IOException, InterruptedException {
            String[] f = LogParser.fields(value.toString());
            k.set(f[LogParser.PATH] + SEP + f[LogParser.HOST]);
            v.set("1\t" + f[LogParser.BYTES]);
            ctx.write(k, v);
        }
    }

    static final class Top implements Comparable<Top> {
        final String path;
        final long count, bytes, hosts;

        Top(String path, long count, long bytes, long hosts) {
            this.path = path; this.count = count; this.bytes = bytes; this.hosts = hosts;
        }

        @Override
        public int compareTo(Top o) {        // request_count DESC, resource_path ASC
            if (count != o.count) {
                return count > o.count ? -1 : 1;
            }
            return compareCodePoints(path, o.path);
        }

        @Override
        public String toString() {
            return path + "\t" + count + "\t" + bytes + "\t" + hosts;
        }
    }

    /** One group = one resource path; its keys arrive sorted by host, so distinct hosts = host changes. */
    public static class Q2Reducer extends Reducer<Text, Text, NullWritable, Text> {
        private final TreeSet<Top> top = new TreeSet<>();

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context ctx) {
            long count = 0, bytes = 0, hosts = 0;
            String prev = null;
            for (Text val : values) {
                String s = val.toString();
                int t = s.indexOf('\t');
                count += Long.parseLong(s.substring(0, t));
                bytes += Long.parseLong(s.substring(t + 1));
                String host = suffix(key.toString());      // the key advances together with the values
                if (!host.equals(prev)) {
                    hosts++;
                    prev = host;
                }
            }
            top.add(new Top(prefix(key.toString()), count, bytes, hosts));
            if (top.size() > TOP_N) {
                top.pollLast();
            }
        }

        @Override
        protected void cleanup(Context ctx) throws IOException, InterruptedException {
            for (Top t : top) {                            // local top-20 of this reducer
                ctx.write(NullWritable.get(), new Text(t.toString()));
            }
        }
    }

    public static class Q2TopMapper extends Mapper<LongWritable, Text, NullWritable, Text> {
        @Override
        protected void map(LongWritable key, Text value, Context ctx) throws IOException, InterruptedException {
            ctx.write(NullWritable.get(), value);
        }
    }

    /** Single reducer: merges the local top-20 lists into the global top-20. */
    public static class Q2TopReducer extends Reducer<NullWritable, Text, NullWritable, Text> {
        @Override
        protected void reduce(NullWritable key, Iterable<Text> values, Context ctx) throws IOException, InterruptedException {
            List<Top> all = new ArrayList<>();
            for (Text v : values) {
                String s = v.toString();
                int c = s.lastIndexOf('\t'), b = s.lastIndexOf('\t', c - 1), a = s.lastIndexOf('\t', b - 1);
                all.add(new Top(s.substring(0, a), Long.parseLong(s.substring(a + 1, b)),
                                Long.parseLong(s.substring(b + 1, c)), Long.parseLong(s.substring(c + 1))));
            }
            Collections.sort(all, Comparator.naturalOrder());
            for (int i = 0; i < Math.min(TOP_N, all.size()); i++) {
                ctx.write(NullWritable.get(), new Text(all.get(i).toString()));
            }
        }
    }

    // ------------------------------------------------------------------ Q3
    public static class Q3Mapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text k = new Text(), v = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context ctx) throws IOException, InterruptedException {
            String[] f = LogParser.fields(value.toString());
            int status = Integer.parseInt(f[LogParser.STATUS]);
            boolean error = status >= 400 && status <= 599;
            // secondary key: the host for error requests, empty for all other requests
            k.set(f[LogParser.LOG_DATE] + "\t" + f[LogParser.LOG_HOUR] + SEP + (error ? f[LogParser.HOST] : ""));
            v.set(error ? "1\t1" : "1\t0");
            ctx.write(k, v);
        }
    }

    public static class Q3Reducer extends Reducer<Text, Text, Text, Text> {
        private final Text k = new Text(), v = new Text();

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context ctx) throws IOException, InterruptedException {
            long total = 0, errors = 0, hosts = 0;
            String prev = null;
            for (Text val : values) {
                String s = val.toString();
                int t = s.indexOf('\t');
                long e = Long.parseLong(s.substring(t + 1));
                total += Long.parseLong(s.substring(0, t));
                errors += e;
                if (e > 0) {
                    String host = suffix(key.toString());
                    if (!host.equals(prev)) {
                        hosts++;
                        prev = host;
                    }
                }
            }
            long micro = (2000000L * errors + total) / (2L * total);   // half-up to 6 decimals, integer math
            k.set(prefix(key.toString()));
            v.set(errors + "\t" + total + "\t" + String.format("%d.%06d", micro / 1000000L, micro % 1000000L)
                  + "\t" + hosts);
            ctx.write(k, v);
        }
    }

    // ------------------------------------------------------------------ driver
    private Job job(String name, String in, String out) throws IOException {
        Job job = Job.getInstance(getConf(), "logetl-" + name);
        job.setJarByClass(Main.class);
        job.setInputFormatClass(TextInputFormat.class);
        FileInputFormat.addInputPath(job, new Path(in));
        FileOutputFormat.setOutputPath(job, new Path(out));
        return job;
    }

    private static void keyed(Job job, Class<? extends Mapper> mapper, Class<? extends Reducer> reducer) {
        job.setMapperClass(mapper);
        job.setCombinerClass(SumReducer.class);
        job.setReducerClass(reducer);
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
    }

    @Override
    public int run(String[] a) throws Exception {
        // records are '\n'-terminated lines only (a bare '\r' is not a record separator)
        getConf().set("textinputformat.record.delimiter", "\n");
        String cmd = a[0];
        if (cmd.equals("parse")) {
            Job job = job("parse", a[1], a[2]);
            job.setMapperClass(ParseMapper.class);
            job.setNumReduceTasks(0);
            job.setOutputKeyClass(NullWritable.class);
            job.setOutputValueClass(Text.class);
            MultipleOutputs.addNamedOutput(job, "malformed", TextOutputFormat.class, NullWritable.class, Text.class);
            if (!job.waitForCompletion(true)) {
                return 1;
            }
            System.out.println("LOGETL_STATS records=" + job.getCounters().findCounter("logetl", "RECORDS").getValue()
                + " malformed=" + job.getCounters().findCounter("logetl", "MALFORMED").getValue());
            return 0;
        }
        if (cmd.equals("q1")) {
            Job job = job("q1", a[1], a[2]);
            keyed(job, Q1Mapper.class, SumReducer.class);
            job.setOutputKeyClass(Text.class);
            job.setOutputValueClass(Text.class);
            return job.waitForCompletion(true) ? 0 : 1;
        }
        if (cmd.equals("q2")) {
            Job agg = job("q2-aggregate", a[1], a[2]);
            keyed(agg, Q2Mapper.class, Q2Reducer.class);
            agg.setPartitionerClass(PrefixPartitioner.class);
            agg.setSortComparatorClass(KeySortComparator.class);
            agg.setGroupingComparatorClass(PrefixGroupingComparator.class);
            agg.setOutputKeyClass(NullWritable.class);
            agg.setOutputValueClass(Text.class);
            if (!agg.waitForCompletion(true)) {
                return 1;
            }
            Job top = job("q2-top20", a[2], a[3]);
            top.setMapperClass(Q2TopMapper.class);
            top.setReducerClass(Q2TopReducer.class);
            top.setNumReduceTasks(1);
            top.setMapOutputKeyClass(NullWritable.class);
            top.setMapOutputValueClass(Text.class);
            top.setOutputKeyClass(NullWritable.class);
            top.setOutputValueClass(Text.class);
            return top.waitForCompletion(true) ? 0 : 1;
        }
        if (cmd.equals("q3")) {
            Job job = job("q3", a[1], a[2]);
            keyed(job, Q3Mapper.class, Q3Reducer.class);
            job.setPartitionerClass(PrefixPartitioner.class);
            job.setSortComparatorClass(KeySortComparator.class);
            job.setGroupingComparatorClass(PrefixGroupingComparator.class);
            job.setOutputKeyClass(Text.class);
            job.setOutputValueClass(Text.class);
            return job.waitForCompletion(true) ? 0 : 1;
        }
        System.err.println("usage: parse|q1|q2|q3 ...");
        return 2;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new Main(), args));
    }
}
