package com.stockanalysis;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.BufferedReader;
import java.io.FileReader;
import java.io.IOException;
import java.net.URI;
import java.util.HashSet;
import java.util.Set;

/**
 * Mapper类：解析CSV文件，提取单词
 * 
 * 输入：CSV格式的文本行 (Text, Sentiment)
 * 输出：Key: sentiment (positive/negative), Value: word
 */
public class SentimentWordMapper extends Mapper<LongWritable, Text, Text, Text> {
    
    private Text sentimentKey = new Text();
    private Text wordValue = new Text();
    private Set<String> stopWords = new HashSet<>();
    
    /**
     * 在setup阶段加载停词列表
     */
    @Override
    protected void setup(Context context) throws IOException, InterruptedException {
        try {
            URI[] cacheFiles = context.getCacheFiles();
            if (cacheFiles != null && cacheFiles.length > 0) {
                String stopwordsPath = "./stopwords";
                BufferedReader reader = new BufferedReader(new FileReader(stopwordsPath));
                String line;
                while ((line = reader.readLine()) != null) {
                    stopWords.add(line.trim().toLowerCase());
                }
                reader.close();
                System.out.println("Loaded " + stopWords.size() + " stop words");
            }
        } catch (Exception e) {
            System.err.println("Error loading stop words: " + e.getMessage());
            e.printStackTrace();
        }
    }
    
    /**
     * Map函数：处理每一行数据
     */
    @Override
    protected void map(LongWritable key, Text value, Context context) 
            throws IOException, InterruptedException {
        
        // 跳过标题行
        String line = value.toString().trim();
        if (line.isEmpty() || line.startsWith("Text,Sentiment")) {
            return;
        }
        
        // 解析CSV行
        String[] parts = parseCsvLine(line);
        if (parts == null || parts.length < 2) {
            return;
        }
        
        String text = parts[0];
        String sentimentStr = parts[1];
        
        // 验证情感标签
        if (!sentimentStr.equals("1") && !sentimentStr.equals("-1")) {
            return;
        }
        
        String sentiment = sentimentStr.equals("1") ? "positive" : "negative";
        sentiment = sentiment.trim().toLowerCase();
        
        // 分词处理
        // 移除标点符号，转换为小写，分割单词
        String cleanedText = text.toLowerCase()
                                 .replaceAll("[^a-z0-9\\s]", " ")  // 移除标点符号
                                 .replaceAll("\\d+", " ")          // 移除数字
                                 .replaceAll("\\s+", " ")          // 合并多个空格
                                 .trim();
        
        String[] words = cleanedText.split("\\s+");
        
        // 输出每个有效单词
        sentimentKey.set(sentiment);
        for (String word : words) {
            word = word.trim();
            
            // 过滤条件：非空、不是停词、长度大于1
            if (!word.isEmpty() && !stopWords.contains(word) && word.length() > 1) {
                wordValue.set(word);
                context.write(sentimentKey, wordValue);
                // 计数器：便于在Job结束后查看正负面词总量
                if ("positive".equals(sentiment)) {
                    context.getCounter("SENTIMENT", "POSITIVE_WORDS").increment(1);
                } else if ("negative".equals(sentiment)) {
                    context.getCounter("SENTIMENT", "NEGATIVE_WORDS").increment(1);
                }
            }
        }
    }
    
    /**
     * 解析CSV行，处理引号内的逗号
     */
    private String[] parseCsvLine(String line) {
        try {
            // 找到最后一个逗号作为分隔符
            int lastComma = line.lastIndexOf(',');
            if (lastComma == -1) {
                return null;
            }
            
            String text = line.substring(0, lastComma).trim();
            String sentiment = line.substring(lastComma + 1).trim();
            
            // 移除文本开头和结尾的引号
            if (text.startsWith("\"") && text.endsWith("\"")) {
                text = text.substring(1, text.length() - 1);
            }
            
            return new String[]{text, sentiment};
        } catch (Exception e) {
            System.err.println("Error parsing line: " + line);
            return null;
        }
    }
}


