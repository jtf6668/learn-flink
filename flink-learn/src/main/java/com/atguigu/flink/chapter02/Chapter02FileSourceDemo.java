package com.atguigu.flink.chapter02;

import com.atguigu.flink.common.bean.WordCount;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;

public class Chapter02FileSourceDemo {

    public static void main(String[] args) throws Exception {
        // 使用 resources 中的本地文件，演示最常见的离线调试方式。
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        env.readTextFile("src/main/resources/input/words.txt")
                .flatMap(new FlatMapFunction<String, WordCount>() {
                    @Override
                    public void flatMap(String value, Collector<WordCount> out) {
                        for (String word : value.split("\\s+")) {
                            out.collect(new WordCount(word, 1L));
                        }
                    }
                })
                .keyBy(WordCount::getWord)
                .sum("count")
                .print();

        env.execute("chapter02-file-source-demo");
    }
}
