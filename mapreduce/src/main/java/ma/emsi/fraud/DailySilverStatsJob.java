package ma.emsi.fraud;

import java.io.IOException;
import java.util.Locale;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.conf.Configured;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.CombineTextInputFormat;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;
import org.apache.hadoop.util.Tool;
import org.apache.hadoop.util.ToolRunner;

/**
 * YARN MapReduce daily aggregation over Silver transactions (/datalake/silver/transactions).
 * Computes exact daily (tx_count, total_amount) without fraud labels (never present in stream).
 */
public class DailySilverStatsJob extends Configured implements Tool {

    public static class DailyMapper extends Mapper<LongWritable, Text, Text, Text> {
        private final Text outDay = new Text();
        private final Text outVal = new Text();

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {
            String line = value.toString().trim();
            if (line.isEmpty()) {
                return;
            }
            String[] cols = line.split("\t", -1);
            if (cols.length < 6) {
                return;
            }
            String ts = cols[1].trim();
            if (ts.length() < 10) {
                return;
            }
            String day = ts.substring(0, 10);
            double amount;
            try {
                amount = Double.parseDouble(cols[5].trim());
            } catch (NumberFormatException e) {
                return;
            }
            long cents = Math.round(amount * 100.0d);
            outDay.set(day);
            outVal.set("1," + cents);
            context.write(outDay, outVal);
        }
    }

    public static class DailyCombiner extends Reducer<Text, Text, Text, Text> {
        private final Text outVal = new Text();

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            long totalCount = 0L;
            long totalCents = 0L;
            for (Text val : values) {
                String[] parts = val.toString().split(",", 2);
                totalCount += Long.parseLong(parts[0]);
                totalCents += Long.parseLong(parts[1]);
            }
            outVal.set(totalCount + "," + totalCents);
            context.write(key, outVal);
        }
    }

    public static class DailyReducer extends Reducer<Text, Text, Text, Text> {
        private final Text outStats = new Text();

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            long totalCount = 0L;
            long totalCents = 0L;
            for (Text val : values) {
                String[] parts = val.toString().split(",", 2);
                totalCount += Long.parseLong(parts[0]);
                totalCents += Long.parseLong(parts[1]);
            }
            String formattedAmount = String.format(Locale.US, "%.2f", totalCents / 100.0d);
            outStats.set(totalCount + "\t" + formattedAmount);
            context.write(key, outStats);
        }
    }

    @Override
    public int run(String[] args) throws Exception {
        if (args.length < 2) {
            System.err.println("Usage: DailySilverStatsJob <silver_input_dir> <hdfs_output_dir>");
            return 2;
        }

        Configuration conf = getConf();
        Job job = Job.getInstance(conf, "silver-daily-tx-and-amount");
        job.setJarByClass(DailySilverStatsJob.class);

        // Combine the 181 small daily partition files (~7 MB total) into 1-2 YARN Map splits
        job.setInputFormatClass(CombineTextInputFormat.class);
        CombineTextInputFormat.setMaxInputSplitSize(job, 64L * 1024L * 1024L);
        job.setOutputFormatClass(TextOutputFormat.class);
        FileInputFormat.setInputDirRecursive(job, true);
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        job.setMapperClass(DailyMapper.class);
        job.setCombinerClass(DailyCombiner.class);
        job.setReducerClass(DailyReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);
        job.setNumReduceTasks(1);

        return job.waitForCompletion(true) ? 0 : 1;
    }

    public static void main(String[] args) throws Exception {
        System.exit(ToolRunner.run(new Configuration(), new DailySilverStatsJob(), args));
    }
}
