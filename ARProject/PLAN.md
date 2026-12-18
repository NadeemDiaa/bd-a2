# PLAN - Assignment #2, Part Two, Item 3: MapReduce `ARDriver.java`

## 1. Objective

Implement the MapReduce job required by Part Two, item 3 of the assignment:

> Write a MapReduce job to calculate the **average rating for each genre in both movies and TV shows**.
> Write the code in **one class named `ARDriver.java`** which contains the Driver, Mapper and Reducer code.
> Use **only the first genre** if more than one exists, and **exclude items with null genres**.
> Bonus: use a **Combiner** that passes **sum and count** (not an average).

Deliverable file: `src/ARDriver.java` (default package, currently an empty stub).

---

## 2. Verified environment (already inspected)

| Item | State |
|---|---|
| IntelliJ project | `/home/nadeemd/bd-a2/ARProject` (`ARProject.iml` already references library `hadoop-client-api-3.2.1`) |
| Hadoop cluster | Docker compose in `/home/nadeemd/bd-a2/docker-compose.yml`: `namenode`, `datanode`, `resourcemanager`, `nodemanager`, `historyserver` (bde2020, Hadoop 3.2.1, Java 8) - all healthy |
| MongoDB | container `mongo` running (used by Part One only - out of scope here) |
| Hadoop jar mount | host `./mapreduce/target` → container `/jars` on **namenode** (currently empty) |
| Data mount | host `./data` → container `/data` on **namenode** |
| HDFS content | only `/rmstate` (YARN state). The assignment data is **not yet in HDFS** - Part Two step 2 still has to be run |
| Converted data | `data/mds.csv` already generated from `data/mds.json` (Part Two step 1 done) |
| Toolchain | `javac`/`jar` 1.8 + full Hadoop 3.2.1 classpath available inside the `namenode` container (`hadoop classpath`) |

Compose services are already up; **do not start/stop/rebuild containers**.

---

## 3. Data profile (`data/mds.csv`)

Header (15 columns, RFC-4180 CSV):

```
link,name,description,released_at,genre,poster,streaming_on,country,number_of_seasons,type,content_rating,imdb_rating,cast_and_crew,uniq_id,scraped_at
```

Relevant column indexes:

| Index | Column | Notes |
|---|---|---|
| 4 | `genre` | quoted comma-separated list, e.g. `"Comedy, Documentary"`; **78 rows empty** |
| 9 | `type` | `Movie` (1232 rows) or `TV Show` (169 rows), never empty |
| 11 | `imdb_rating` | `"7.8/10"` or `"7/10"`; **195 rows empty** |

Facts the implementation must respect (measured, 1401 data rows):

- 1401 records + 1 header line (`wc -l` = 1402).
- 926 rows have **more than one genre** → use only the part before the first comma, trimmed.
- 78 rows have an empty genre → **must be skipped** (assignment requirement).
- 195 rows have an empty `imdb_rating` → skip them too (they cannot contribute to an average).
- `description`, `cast_and_crew`, etc. contain commas, double quotes and `""` escapes → **a naive `line.split(",")` is wrong**. The mapper must use a quote-aware CSV parser.
- The Python converter replaced embedded newlines with spaces, so **each record is exactly one line** (safe for `TextInputFormat`).
- After filtering (non-null genre + rating), 38 distinct `(type, first genre)` groups remain, e.g. `Movie/Drama` has 270 rated records.

### 3.1 Problems found - each one MUST be fixed/handled

| # | Problem | Impact if ignored | Fix (where) |
|---|---|---|---|
| P1 | HDFS contains no assignment data (only `/rmstate`) | Job has no input and fails immediately | User copies `/data/mds.csv` to HDFS `/input` (section 7). Executor must not do it |
| P2 | `/jars` is empty (no job jar built yet) | `hadoop jar /jars/ar.jar` cannot be found | Compile step produces `/jars/ar.jar` (section 6) before the user runs the job |
| P3 | `description`, `cast_and_crew` etc. contain commas, quotes and `""` escapes | Naive `split(",")` shifts the columns → wrong genre/type/rating | Quote-aware CSV splitter in the mapper (4.2) |
| P4 | 78 rows have an empty `genre` | A bogus empty-genre group appears in the output | Skip the record (4.2 step 5) - assignment requirement |
| P5 | 926 rows have multiple genres (`"Comedy, Documentary"`) | A record is counted under genres it is not keyed by | Use only the first genre, trimmed (4.2 step 6) - assignment requirement |
| P6 | 195 rows have an empty `imdb_rating` | `Double.parseDouble("")` throws, or 0 skews the average | Skip the record (4.2 step 8, decision D3) |
| P7 | Ratings come in two shapes: `7/10` and `7.8/10` | `Double.parseDouble("7.8/10")` throws | Take the substring before `/`, then parse (4.2 step 9) |
| P8 | First CSV line is the header | Header parsed as a record / parse exception | Skip lines starting with `link,` (4.2 step 2) |
| P9 | A malformed/short row could have < 12 fields | `IndexOutOfBoundsException` kills the map task | Field-count guard (4.2 step 4) |
| P10 | Data uses type `TV Show`, while assignment Note #2 shows `TV` | Cosmetic mismatch with the sample output | Keep the raw value (decision D1); one-line normalization documented if the user wants `TV` |
| P11 | IntelliJ library and cluster are Hadoop 3.2.1 / Java 8 | `var`, text blocks, `List.of` etc. fail on the cluster | Java 8 syntax only (section 4 preamble) |
| P12 | Records with embedded newlines would break `TextInputFormat` | A record split over two lines | Already prevented by `scripts/json_to_csv.py` (newlines replaced by spaces) - no action, just do not re-generate the CSV without that rule |

---

## 4. File to implement: `src/ARDriver.java`

Java 8 syntax only (the cluster is Java 8 and the project compiles against Hadoop 3.2.1).
Default package, one top-level class, everything else as static nested classes.

```java
public class ARDriver {
    public static class ARMapper   extends Mapper<LongWritable, Text, Text, Text> { ... }
    public static class ARCombiner extends Reducer<Text, Text, Text, Text>        { ... }  // bonus
    public static class ARReducer  extends Reducer<Text, Text, Text, Text>        { ... }
    public static void main(String[] args) throws Exception { ... }
}
```

Imports needed: `org.apache.hadoop.conf.Configuration`, `org.apache.hadoop.fs.Path`,
`org.apache.hadoop.io.{LongWritable, Text}`,
`org.apache.hadoop.mapreduce.{Job, Mapper, Reducer}`,
`org.apache.hadoop.mapreduce.lib.input.FileInputFormat`,
`org.apache.hadoop.mapreduce.lib.output.FileOutputFormat`, `java.io.IOException`,
plus `java.util.ArrayList/List` (or an array) for the CSV splitter.

### 4.1 Driver (`main`)

1. Validate `args.length == 2` (`<input path> <output path>`); otherwise print a usage message and `System.exit(1)`.
2. `Configuration conf = new Configuration();`
3. `Job job = Job.getInstance(conf, "Average rating per type and genre");`
4. Configure:
   - `job.setJarByClass(ARDriver.class);`
   - `job.setMapperClass(ARMapper.class);`
   - `job.setCombinerClass(ARCombiner.class);` ← bonus
   - `job.setReducerClass(ARReducer.class);`
   - `job.setMapOutputKeyClass(Text.class); job.setMapOutputValueClass(Text.class);`
   - `job.setOutputKeyClass(Text.class); job.setOutputValueClass(Text.class);`
   - `FileInputFormat.addInputPath(job, new Path(args[0]));`
   - `FileOutputFormat.setOutputPath(job, new Path(args[1]));`
5. **Do NOT** call `job.setNumReduceTasks(...)` - the default is 1 reducer, which guarantees the single output file `part-r-00000` required by the deliverables.
6. Exit with `System.exit(job.waitForCompletion(true) ? 0 : 1);`

### 4.2 Mapper

Input: `LongWritable` offset, `Text` line. Output: `Text` key, `Text` value.

1. `String line = value.toString();`
2. Skip the header: if the line starts with `link,name,description` (or `link,`), return.
3. Parse the line with a private static quote-aware CSV splitter:
   - iterate characters, track `inQuotes`, treat `""` inside quotes as a literal `"`, split on `,` only when not inside quotes;
   - return the list of fields.
4. Guard: if `fields.size()` is smaller than 12, return (malformed line).
5. `String genreField = fields.get(4).trim();` → if empty, **return** (null/empty genre excluded).
6. `String firstGenre = genreField.split(",")[0].trim();` (first genre only).
7. `String type = fields.get(9).trim();` → if empty, return.
8. `String ratingField = fields.get(11).trim();` → if empty, return.
9. Parse the rating: take the text before `/` (handles both `7/10` and `7.8/10`), `Double.parseDouble` inside a try/catch (on failure return).
10. Emit:
    - key: `new Text(type + ", " + firstGenre)` (e.g. `Movie, Drama`, `TV Show, Comedy`)
    - value: `new Text(rating + ",1")` → i.e. `sum,count` of this single record.

### 4.3 Combiner (bonus)

`Reducer<Text, Text, Text, Text>` reused as combiner, identical aggregation logic to the reducer **but emitting `"sum,count"` instead of dividing**:

1. For each key, iterate values; each value is `"sum,count"` → parse both parts.
2. Accumulate `sum` (double) and `count` (int).
3. `context.write(key, new Text(sum + "," + count));`

This is exactly the bonus requirement: the combiner passes **sum and count, never an average**.

### 4.4 Reducer

1. For each key, iterate values (`"sum,count"` strings from combiner or mapper), accumulate `sum` and `count`.
2. Guard `count == 0` → skip.
3. `double avg = sum / count;`
4. `context.write(key, new Text(String.format("%.1f", avg)));` (one decimal, matching the assignment's Note #2 sample output).

### 4.5 Output format (Note #2)

The assignment shows the output as `Movie, Drama, 7.8`. To reproduce it exactly:
- the key is already `"Movie, Drama"` (comma + space),
- in the driver set `conf.set("mapreduce.output.textoutputformat.separator", ", ");` so the key/value separator is `", "` instead of the default tab.

Resulting `part-r-00000` lines look like:

```
Movie, Action & Adventure, 6.8
Movie, Drama, 6.9
TV Show, Comedy, 7.2
...
```

(If a plain tab-separated output is preferred, simply drop that `conf.set` line - the rest of the logic is unchanged.)

---

## 5. Decisions and rationale

| # | Decision | Rationale |
|---|---|---|
| D1 | Key = raw `type` value (`Movie` / `TV Show`) + `", "` + first genre | Faithful to the data; the Note #2 sample `TV` is illustrative. If the user prefers the exact `TV` label, it is a one-line change (`type.equals("TV Show") ? "TV" : type`). |
| D2 | Mapper value = `Text("sum,count")` instead of a custom `Writable` | Same value format flows through mapper → combiner → reducer, so the combiner is a drop-in and the reducer computes `sum/count` in both cases. No extra class needed. |
| D3 | Skip rows with empty `imdb_rating` | They cannot contribute to an average; counting them as 0 would distort results. |
| D4 | Quote-aware CSV splitting in the mapper | The `description`/`cast_and_crew` fields contain commas and quotes; naive splitting would shift the `genre`/`type`/`imdb_rating` columns. |
| D5 | Keep 1 reducer (default) | Deliverable is a single `part-r-00000`. |
| D6 | `String.format("%.1f", avg)` for output | Matches the one-decimal style of Note #2. |
| D7 | Combiner = nested `Reducer` subclass, not a `Mapper` | It performs the same `(sum,count)` aggregation at map-output level; the classic combiner pattern. |

---

## 6. Build / compile check (allowed executor action)

The executor **may** compile the code to verify correctness, but **must not run the job**. Compile inside the existing `namenode` container (Java 8 + Hadoop 3.2.1), never with a host venv/pip:

```bash
# 1) stage the source in the running namenode container
docker exec namenode mkdir -p /tmp/ar-build
docker cp /home/nadeemd/bd-a2/ARProject/src/ARDriver.java namenode:/tmp/ar-build/ARDriver.java

# 2) compile against the cluster's Hadoop classpath and package the jar into /jars
#    (/jars is mounted from host ./mapreduce/target)
docker exec namenode bash -lc 'cd /tmp/ar-build && rm -f *.class /jars/ar.jar && javac -cp "$(hadoop classpath)" -d . ARDriver.java && jar cf /jars/ar.jar *.class && ls -l /jars/ar.jar'
```

- Expected: `javac` finishes with no errors and `/home/nadeemd/bd-a2/mapreduce/target/ar.jar` exists on the host.
- The `mesg: ttyname failed` warning from `bash -lc` inside the container is harmless.
- Do not copy the source into the HDFS data dir; `/tmp/ar-build` is fine.

---

## 7. Execution handoff - THE EXECUTOR MUST NOT RUN THE JOB

> **IMPORTANT:** The executor must NOT execute the MapReduce job (`hadoop jar`), must NOT copy data into HDFS, and must NOT start/stop containers. Only writing the code + the compile check of section 6 is in scope.
> Instead, the executor must **ask the user to run** the commands below and, **if needed, ask the user to paste back the output** (`part-r-00000`), then compare it with the expected shape.

Commands for the user to run (Part Two step 2 + running the job):

```bash
# a) put the already-converted CSV into HDFS (namenode has ./data mounted at /data)
docker exec namenode hdfs dfs -mkdir -p /input
docker exec namenode hdfs dfs -put -f /data/mds.csv /input/mds.csv
docker exec namenode hdfs dfs -ls /input

# b) remove any previous output, then run the job (1 reducer -> part-r-00000)
docker exec namenode hdfs dfs -rm -r -f /output/ar_out
docker exec namenode hadoop jar /jars/ar.jar ARDriver /input/mds.csv /output/ar_out

# c) show the result
docker exec namenode hdfs dfs -cat /output/ar_out/part-r-00000

# d) (optional) save the deliverable part-r-00000 on the host (mapreduce/target)
docker exec namenode hdfs dfs -get /output/ar_out/part-r-00000 /jars/part-r-00000
```

Troubleshooting hints to give the user: check `docker logs namenode --tail 100`, the YARN UI at `http://localhost:8088`, and make sure `/output/ar_out` does not already exist (MapReduce refuses to overwrite an output directory).

The user's output should be ~30-40 lines, one per `(type, first genre)` group, sorted, with values between ~4 and ~9.

---

## 8. Acceptance checklist

- [ ] Every problem in section 3.1 (P1-P12) is fixed or explicitly handled.
- [ ] `src/ARDriver.java` is the only source file changed; default package; single top-level class `ARDriver`.
- [ ] Driver configures mapper, combiner, reducer, map/output key/value types, input/output paths from args, and exits with `waitForCompletion`.
- [ ] Mapper parses CSV quote-aware, skips the header, skips empty genres, takes only the first genre, skips empty/invalid ratings, emits `"Type, Genre" -> "rating,1"`.
- [ ] Combiner aggregates and emits `"sum,count"` (never an average) - bonus requirement.
- [ ] Reducer computes `sum/count` and writes one decimal.
- [ ] Output separator set to `", "` so lines match `Movie, Drama, 7.8` (Note #2).
- [ ] Compiles inside the `namenode` container against `hadoop classpath` (section 6).
- [ ] The job was **not** executed by the executor; the user was asked to run it and to share the output.

## 9. Out of scope

- Part One (MongoDB `moviesDB`/`moviesColl`, queries, `mDBQ.txt`/`mDBR.txt`) - already handled, do not touch.
- Part Two items 1 (JSON→CSV, already done at `data/mds.csv`) and 2 (HDFS copy - left to the user per section 7).
- Git operations.
