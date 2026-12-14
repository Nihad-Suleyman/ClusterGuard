import java.io.IOException;
import java.util.regex.*;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;
public class EventCount {
  private static final Pattern HDFS = Pattern.compile("^\\d{6}\\s+\\d{6}\\s+\\d+\\s+(\\S+)\\s+(\\S+):");
  public static class MapperImpl extends Mapper<LongWritable,Text,Text,LongWritable> {
    private final static LongWritable ONE = new LongWritable(1);
    public void map(LongWritable offset, Text line, Context ctx) throws IOException, InterruptedException {
      Matcher m = HDFS.matcher(line.toString());
      String key = m.find() ? m.group(1)+"|"+m.group(2) : "UNPARSED";
      ctx.write(new Text(key), ONE);
    }
  }
  public static class Sum extends Reducer<Text,LongWritable,Text,LongWritable> {
    public void reduce(Text key, Iterable<LongWritable> values, Context ctx) throws IOException, InterruptedException {
      long sum=0; for (LongWritable v:values) sum+=v.get(); ctx.write(key,new LongWritable(sum));
    }
  }
  public static void main(String[] args) throws Exception {
    if(args.length!=2) throw new IllegalArgumentException("input output");
    Job j=Job.getInstance(new Configuration(),"ClusterGuard event aggregation");
    j.setJarByClass(EventCount.class); j.setMapperClass(MapperImpl.class); j.setCombinerClass(Sum.class); j.setReducerClass(Sum.class);
    j.setOutputKeyClass(Text.class); j.setOutputValueClass(LongWritable.class);
    FileInputFormat.addInputPath(j,new Path(args[0])); FileOutputFormat.setOutputPath(j,new Path(args[1]));
    System.exit(j.waitForCompletion(true)?0:1);
  }
}
