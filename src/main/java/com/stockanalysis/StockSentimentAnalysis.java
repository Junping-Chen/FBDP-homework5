package com.stockanalysis;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.FileOutputFormat;

import java.net.URI;

/**
 * 主驱动程序：股票情感分析 - 统计正面和负面新闻中的高频词
 * 
 * 程序流程：
 * 单个MapReduce任务：
 * - Mapper: 解析CSV，提取单词，输出 (sentiment, word)
 * - Reducer: 统计词频，排序，输出每个情感的Top 100高频词
 */
public class StockSentimentAnalysis {
    
    public static void main(String[] args) throws Exception {
        if (args.length != 3) {
            System.err.println("Usage: StockSentimentAnalysis <input_path> <stopwords_path> <output_path>");
            System.err.println("Example: hadoop jar stock-sentiment-analysis-1.0-SNAPSHOT.jar /usr/local/hadoop/input/stock_data.csv /usr/local/hadoop/input/stop-word-list.txt /usr/local/hadoop/output");
            System.exit(-1);
        }
        
        String inputPath = args[0];
        String stopwordsPath = args[1];
        String outputPath = args[2];
        
        Configuration conf = new Configuration();
        
        // 删除输出目录（如果存在）
        FileSystem fs = FileSystem.get(conf);
        Path outputDir = new Path(outputPath);
        if (fs.exists(outputDir)) {
            fs.delete(outputDir, true);
            System.out.println("Deleted existing output directory: " + outputPath);
        }
        
        // 创建MapReduce作业
        Job job = Job.getInstance(conf, "Stock Sentiment Word Frequency Analysis");
        job.setJarByClass(StockSentimentAnalysis.class);
        
        // 添加停词文件到分布式缓存
        job.addCacheFile(new URI(stopwordsPath + "#stopwords"));
        
        // 设置Mapper和Reducer
        job.setMapperClass(SentimentWordMapper.class);
        job.setReducerClass(TopWordsReducer.class);
        // 自定义分区器：固定 negative -> r-00000, positive -> r-00001
        job.setPartitionerClass(CustomSentimentPartitioner.class);
        
        // 设置Map输出类型
        job.setMapOutputKeyClass(Text.class);
        job.setMapOutputValueClass(Text.class);
        
        // 设置最终输出类型
        job.setOutputKeyClass(Text.class);
        job.setOutputValueClass(IntWritable.class);
        
        // 设置Reducer数量为2，分别处理positive和negative
        job.setNumReduceTasks(2);
        
        // 设置输入输出路径
        FileInputFormat.addInputPath(job, new Path(inputPath));
        FileOutputFormat.setOutputPath(job, new Path(outputPath));
        
        // 执行作业
        boolean success = job.waitForCompletion(true);
        
        if (success) {
            System.out.println("Job completed successfully!");
            System.out.println("Results are in: " + outputPath);
        } else {
            System.err.println("Job failed!");
        }
        
        System.exit(success ? 0 : 1);
    }
}

