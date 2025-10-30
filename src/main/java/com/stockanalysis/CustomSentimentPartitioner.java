package com.stockanalysis;

import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Partitioner;

public class CustomSentimentPartitioner extends Partitioner<Text, Text> {
	@Override
	public int getPartition(Text key, Text value, int numPartitions) {
		if (numPartitions <= 0) {
			return 0;
		}
		String s = key.toString();
		if (s != null) {
			s = s.trim().toLowerCase();
		}
		if ("negative".equals(s)) {
			return 0 % numPartitions;
		}
		if ("positive".equals(s)) {
			return 1 % numPartitions;
		}
		// Fallback: stable hash
		return (s == null ? 0 : (s.hashCode() & Integer.MAX_VALUE)) % numPartitions;
	}
}
