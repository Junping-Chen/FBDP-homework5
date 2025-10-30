package com.stockanalysis;

import org.apache.hadoop.io.IntWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;

import java.io.IOException;
import java.util.*;

/**
 * TopWordsReducer：统计词频，选出前100个高频单词，并按频次降序排序
 * 
 * 输入：Key: sentiment (positive/negative), Value: [word, word, word, ...]
 * 输出：Key: word, Value: count (按count降序，每个情感输出前100个)
 */
public class TopWordsReducer extends Reducer<Text, Text, Text, IntWritable> {
    
    private static final int TOP_N = 100;
    
    @Override
    protected void reduce(Text key, Iterable<Text> values, Context context) 
            throws IOException, InterruptedException {
        
        String sentiment = key.toString();
        
        // 第一步：统计每个单词的出现次数
        Map<String, Integer> wordCountMap = new HashMap<>();
        for (Text value : values) {
            String word = value.toString();
            wordCountMap.put(word, wordCountMap.getOrDefault(word, 0) + 1);
        }
        
        // 第二步：按词频排序（降序）
        // 使用TreeMap，Key为count（降序），Value为该count对应的单词列表
        TreeMap<Integer, List<String>> sortedWords = new TreeMap<>(Collections.reverseOrder());
        
        for (Map.Entry<String, Integer> entry : wordCountMap.entrySet()) {
            String word = entry.getKey();
            int count = entry.getValue();
            
            sortedWords.putIfAbsent(count, new ArrayList<>());
            sortedWords.get(count).add(word);
        }
        
        // 第三步：输出前100个单词
        int outputCount = 0;
        Text outputKey = new Text();
        IntWritable outputValue = new IntWritable();
        
        outerLoop:
        for (Map.Entry<Integer, List<String>> entry : sortedWords.entrySet()) {
            int count = entry.getKey();
            List<String> words = entry.getValue();
            
            // 对同频次的单词按字母顺序排序
            Collections.sort(words);
            
            for (String word : words) {
                if (outputCount >= TOP_N) {
                    break outerLoop;
                }
                
                outputKey.set(word);
                outputValue.set(count);
                context.write(outputKey, outputValue);
                outputCount++;
            }
        }
        
        System.out.println("Sentiment: " + sentiment + " - Output " + outputCount + " top words");
    }
}

