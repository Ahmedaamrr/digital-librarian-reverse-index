import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;
import java.net.URI;
import java.util.HashSet;
import java.util.Set;
import java.util.StringTokenizer;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;

public class ReverseIndexMapper extends Mapper<Object, Text, Text, Text> {

    private Set<String> stopWords = new HashSet<>();
    private Text word    = new Text();
    private Text docInfo = new Text();

    @Override
    protected void setup(Context context) throws IOException, InterruptedException {
        // Load stopwords.txt from the Distributed Cache
        URI[] cacheFiles = context.getCacheFiles();
        if (cacheFiles != null && cacheFiles.length > 0) {
            for (URI uri : cacheFiles) {
                if (uri.toString().endsWith("stopwords.txt")) {
                    try (BufferedReader br = new BufferedReader(new FileReader("stopwords.txt"))) {
                        String line;
                        while ((line = br.readLine()) != null) {
                            line = line.trim().toLowerCase();
                            if (!line.isEmpty()) {
                                stopWords.add(line);
                            }
                        }
                    }
                }
            }
        }
    }

    @Override
    protected void map(Object key, Text value, Context context)
            throws IOException, InterruptedException {

        // Get the document name from the input split
        String docName = ((FileSplit) context.getInputSplit()).getPath().getName();

        // Normalize: lowercase and remove punctuation
        String line = value.toString().toLowerCase().replaceAll("[^a-z0-9\\s]", "");

        StringTokenizer tokenizer = new StringTokenizer(line);
        while (tokenizer.hasMoreTokens()) {
            String token = tokenizer.nextToken().trim();

            // Skip empty, stop words, tokens starting with digits (e.g. 0023m), and single chars
            if (token.isEmpty() || stopWords.contains(token)
                    || token.matches(".*\\d.*") || token.length() < 2) {
                continue;
            }

            // Emit: word -> docName:1
            word.set(token);
            docInfo.set(docName + ":1");
            context.write(word, docInfo);
        }
    }
}
