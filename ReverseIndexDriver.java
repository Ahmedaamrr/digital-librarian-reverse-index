import java.net.URI;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

public class ReverseIndexDriver {

    public static void main(String[] args) throws Exception {

        if (args.length < 3) {
            System.err.println("Usage: ReverseIndexDriver <input_path> <output_path> <stopwords_path>");
            System.exit(1);
        }

        Configuration conf = new Configuration();
        Job job = Job.getInstance(conf, "Digital Librarian - Reverse Index");

        // Driver class
        job.setJarByClass(ReverseIndexDriver.class);

        // Mapper, Combiner, Reducer
        job.setMapperClass(ReverseIndexMapper.class);
        job.setCombinerClass(ReverseIndexCombiner.class);
        job.setReducerClass(ReverseIndexReducer.class);

        // Output types
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        // Add stopwords.txt to the Distributed Cache so all nodes can access it
        job.addCacheFile(new URI(args[2] + "#stopwords.txt"));

        // Input / Output paths
        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        // Exit when job completes
        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
