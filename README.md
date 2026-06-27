# The Digital Librarian — Distributed Reverse Index
**Big Data Analytics: Mini Project 1**

---

## Project Structure

```
reverse_index/
├── ReverseIndexDriver.java    # Job configuration and entry point
├── ReverseIndexMapper.java    # Tokenizes text, emits (word, doc:1)
├── ReverseIndexCombiner.java  # Local aggregation (Bonus: reduces shuffle size)
├── ReverseIndexReducer.java   # Builds final reverse index entries
├── stopwords.txt              # Common words filtered before indexing
└── README.md
```

---

## Prerequisites

- Hadoop 3.x installed and configured
- Java JDK 8 or higher
- `HADOOP_HOME` environment variable set
- Input books as `.txt` files (10–20 books from Project Gutenberg)

---

## Step 1 — Download Books from Project Gutenberg

```bash
mkdir -p /hadoop-cluster/project1/books
# Books used in this project:
wget -O /hadoop-cluster/project1/books/alice_in_wonderland.txt    https://www.gutenberg.org/files/11/11-0.txt
wget -O /hadoop-cluster/project1/books/count_of_monte_cristo.txt  https://www.gutenberg.org/files/1184/1184-0.txt
wget -O /hadoop-cluster/project1/books/crime_and_punishment.txt   https://www.gutenberg.org/files/2554/2554-0.txt
wget -O /hadoop-cluster/project1/books/dracula.txt                https://www.gutenberg.org/files/345/345-0.txt
wget -O /hadoop-cluster/project1/books/frankenstein.txt           https://www.gutenberg.org/files/84/84-0.txt
wget -O /hadoop-cluster/project1/books/great_expectations.txt     https://www.gutenberg.org/files/1400/1400-0.txt
wget -O /hadoop-cluster/project1/books/moby_dick.txt              https://www.gutenberg.org/files/2701/2701-0.txt
wget -O /hadoop-cluster/project1/books/pride_and_prejudice.txt    https://www.gutenberg.org/files/1342/1342-0.txt
wget -O /hadoop-cluster/project1/books/sherlock_holmes.txt        https://www.gutenberg.org/files/1661/1661-0.txt
wget -O /hadoop-cluster/project1/books/tale_of_two_cities.txt     https://www.gutenberg.org/files/98/98-0.txt
```

---

## Step 2 — Upload to HDFS

```bash
# Create directories
hdfs dfs -mkdir -p /user/student/library
hdfs dfs -mkdir -p /user/student/resources

# Upload books
hdfs dfs -put /hadoop-cluster/project1/books/*.txt /user/student/library/

# Upload stopwords
hdfs dfs -put /hadoop-cluster/project1/stopwords.txt /user/student/resources/stopwords.txt

# Verify
hdfs dfs -ls /user/student/library/
```

---

## Step 3 — Compile the Java Source Files

```bash
# Navigate to your project directory
cd /hadoop-cluster/project1

# Create output directory for .class files
rm -rf build && mkdir build

# Compile — uses all Hadoop jars dynamically (glob expansion fix)
javac -classpath $(find $HADOOP_HOME/share/hadoop -name "*.jar" | tr '\n' ':') \
  -d build \
  ReverseIndexDriver.java \
  ReverseIndexMapper.java \
  ReverseIndexCombiner.java \
  ReverseIndexReducer.java
```

---

## Step 4 — Package into a JAR

```bash
jar -cvf reverse_index.jar -C build .
```

---

## Step 5 — Run the MapReduce Job

```bash
hadoop jar reverse_index.jar ReverseIndexDriver \
  /user/student/library \
  /user/student/output \
  /user/student/resources/stopwords.txt
```

> **Note:** The output directory must not exist before running. If re-running:
> ```bash
> hdfs dfs -rm -r /user/student/output
> ```

---

## Step 6 — View the Output

```bash
# View all results
hdfs dfs -cat /user/student/output/part-r-00000

# Or copy to local
hdfs dfs -get /user/student/output/part-r-00000 ./reverse_index_result.txt
```

**Expected output format:**
```
hadoop --> book1.txt:12, book3.txt:5
whale  --> moby_dick.txt:1226, frankenstein.txt:2
```

---

## Scalability Experiment (Performance Analysis)

Run the **same job** on three cluster configurations and record execution time:

| Run | Nodes | Command Flag         |
|-----|-------|----------------------|
| 1   | 1     | Pseudo-distributed   |
| 2   | 2     | 2-node cluster       |
| 3   | 3–5   | Full cluster         |

```bash
# Time each run
time hadoop jar reverse_index.jar ReverseIndexDriver \
  /user/student/library \
  /user/student/output_N \
  /user/student/resources/stopwords.txt
```

Record **T1**, **T2**, **T3** then calculate Speedup:
```
S2 = T1 / T2
S3 = T1 / T3
```

---

## Bonus — Effect of Number of Reducers

To test how reducer count affects shuffle time, add `-D mapreduce.job.reduces=N`:

```bash
hadoop jar reverse_index.jar ReverseIndexDriver \
  -D mapreduce.job.reduces=3 \
  /user/student/library \
  /user/student/output_3r \
  /user/student/resources/stopwords.txt
```

Try with `1`, `2`, `3`, `4` reducers and compare shuffle times from the job logs.
