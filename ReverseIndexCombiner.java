import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/**
 * Combiner — runs locally on each Mapper's output node.
 * Aggregates per-document counts before the shuffle phase,
 * significantly reducing network I/O.
 *
 * Input:  (word, [docName:1, docName:1, ...])
 * Output: (word, [docName:partialCount, ...])
 */
public class ReverseIndexCombiner extends Reducer<Text, Text, Text, Text> {

    private Text result = new Text();

    @Override
    protected void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {

        // Aggregate counts per document locally
        Map<String, Integer> docCounts = new HashMap<>();

        for (Text val : values) {
            String valStr = val.toString();
            int colonIdx = valStr.lastIndexOf(":");
            if (colonIdx == -1) continue;

            String docName = valStr.substring(0, colonIdx);
            int count = 1;
            try {
                count = Integer.parseInt(valStr.substring(colonIdx + 1));
            } catch (NumberFormatException e) {
                count = 1;
            }

            docCounts.merge(docName, count, Integer::sum);
        }

        // Emit one (word, docName:partialCount) per document
        for (Map.Entry<String, Integer> entry : docCounts.entrySet()) {
            result.set(entry.getKey() + ":" + entry.getValue());
            context.write(key, result);
        }
    }
}
