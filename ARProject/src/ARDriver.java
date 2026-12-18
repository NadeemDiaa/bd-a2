import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.Reducer;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;


public class ARDriver {

    public static class ARMapper extends Mapper<LongWritable, Text, Text, Text> {

        @Override
        protected void map(LongWritable key, Text value, Context context)
                throws IOException, InterruptedException {
            String line = value.toString();


            if (line.startsWith("link,")) {
                return;
            }

            List<String> fields = splitCsv(line);
            if (fields.size() < 12) {
                return;
            }

            String genreField = fields.get(4).trim();
            if (genreField.isEmpty()) {
                return;
            }


            String firstGenre = genreField.split(",")[0].trim();
            if (firstGenre.isEmpty()) {
                return;
            }

            String type = fields.get(9).trim();
            if (type.isEmpty()) {
                return;
            }

            String ratingField = fields.get(11).trim();
            if (ratingField.isEmpty()) {
                return;
            }


            String ratingPart = ratingField;
            int slash = ratingPart.indexOf('/');
            if (slash >= 0) {
                ratingPart = ratingPart.substring(0, slash).trim();
            }

            double rating;
            try {
                rating = Double.parseDouble(ratingPart);
            } catch (NumberFormatException e) {
                return;
            }

            context.write(new Text(type + ", " + firstGenre), new Text(rating + ",1"));
        }


        private static List<String> splitCsv(String line) {
            List<String> fields = new ArrayList<String>();
            StringBuilder current = new StringBuilder();
            boolean inQuotes = false;

            for (int i = 0; i < line.length(); i++) {
                char c = line.charAt(i);
                if (inQuotes) {
                    if (c == '"') {
                        if (i + 1 < line.length() && line.charAt(i + 1) == '"') {
                            current.append('"');
                            i++;
                        } else {
                            inQuotes = false;
                        }
                    } else {
                        current.append(c);
                    }
                } else {
                    if (c == '"') {
                        inQuotes = true;
                    } else if (c == ',') {
                        fields.add(current.toString());
                        current.setLength(0);
                    } else {
                        current.append(c);
                    }
                }
            }
            fields.add(current.toString());
            return fields;
        }
    }


    public static class ARCombiner extends Reducer<Text, Text, Text, Text> {

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            double sum = 0.0;
            int count = 0;

            for (Text value : values) {
                String[] parts = value.toString().split(",");
                if (parts.length != 2) {
                    continue;
                }
                try {
                    sum += Double.parseDouble(parts[0]);
                    count += Integer.parseInt(parts[1]);
                } catch (NumberFormatException e) {

                }
            }

            if (count > 0) {
                context.write(key, new Text(sum + "," + count));
            }
        }
    }

    public static class ARReducer extends Reducer<Text, Text, Text, Text> {

        @Override
        protected void reduce(Text key, Iterable<Text> values, Context context)
                throws IOException, InterruptedException {
            double sum = 0.0;
            int count = 0;

            for (Text value : values) {
                String[] parts = value.toString().split(",");
                if (parts.length != 2) {
                    continue;
                }
                try {
                    sum += Double.parseDouble(parts[0]);
                    count += Integer.parseInt(parts[1]);
                } catch (NumberFormatException e) {
                    // Ignore malformed values.
                }
            }

            if (count == 0) {
                return;
            }

            double avg = sum / count;
            context.write(key, new Text(String.format("%.1f", avg)));
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length != 2) {
            System.err.println("Usage: ARDriver <input path> <output path>");
            System.exit(1);
        }

        Configuration conf = new Configuration();
        // Output key/value separator: ", " so lines look like "Movie, Drama, 7.8".
        conf.set("mapreduce.output.textoutputformat.separator", ", ");

        Job job = Job.getInstance(conf, "Average rating per type and genre");
        job.setJarByClass(ARDriver.class);
        job.setMapperClass(ARMapper.class);
        job.setCombinerClass(ARCombiner.class);
        job.setReducerClass(ARReducer.class);

        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(Text.class);

        FileInputFormat.addInputPath(job, new Path(args[0]));
        FileOutputFormat.setOutputPath(job, new Path(args[1]));

        System.exit(job.waitForCompletion(true) ? 0 : 1);
    }
}
