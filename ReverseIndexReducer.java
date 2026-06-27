import java.io.IOException;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Collectors;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

/**
 * Reducer — builds the final reverse index entry for each word.
 *
 * Input:  (word, [docName:count, docName:count, ...])
 * Output: "word --> docA.txt:12, docB.txt:5, ..."
 */
public class ReverseIndexReducer extends Reducer<Text, Text, Text, Text> {

    private Text result = new Text();

    @Override
    protected void reduce(Text key, Iterable<Text> values, Context context)
            throws IOException, InterruptedException {

        // Aggregate all counts per document (combiner may have partially summed them)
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

        // Sort by frequency descending, then alphabetically for ties
        String indexEntry = docCounts.entrySet().stream()
                .sorted((a, b) -> {
                    int cmp = b.getValue().compareTo(a.getValue());
                    return cmp != 0 ? cmp : a.getKey().compareTo(b.getKey());
                })
                .map(e -> e.getKey() + ":" + e.getValue())
                .collect(Collectors.joining(", "));

        // Emit final format: word --> docA.txt:12, docB.txt:5
        result.set("--> " + indexEntry);
        context.write(key, result);
    }
}
