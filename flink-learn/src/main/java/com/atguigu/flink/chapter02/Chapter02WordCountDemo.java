package com.atguigu.flink.chapter02;

import com.atguigu.flink.common.bean.WordCount;
import com.atguigu.flink.common.util.DemoData;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;

public class Chapter02WordCountDemo {

    public static void main(String[] args) throws Exception {
        // 第 2 章快速上手示例：直接在本地构造词频统计作业。
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        env.fromCollection(DemoData.sentences())
                // 将一行文本拆成多个单词，为后续 keyBy 聚合做准备。
                .flatMap(new FlatMapFunction<String, WordCount>() {
                    @Override
                    public void flatMap(String value, Collector<WordCount> out) {
                        for (String word : value.split("\\s+")) {
                            out.collect(new WordCount(word, 1L));
                        }
                    }
                })
                // 按单词分组后累加次数，得到标准的流式 WordCount。
                .keyBy(WordCount::getWord)
                .sum("count")
                .print();

        env.execute("chapter02-word-count-demo");
    }
}
