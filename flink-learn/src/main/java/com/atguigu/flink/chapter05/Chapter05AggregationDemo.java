package com.atguigu.flink.chapter05;

import com.atguigu.flink.common.bean.WordCount;
import com.atguigu.flink.common.util.DemoData;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;

public class Chapter05AggregationDemo {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        env.fromCollection(DemoData.sentences())
                .flatMap(new FlatMapFunction<String, WordCount>() {
                    @Override
                    public void flatMap(String value, Collector<WordCount> out) {
                        for (String word : value.split("\\s+")) {
                            out.collect(new WordCount(word, 1L));
                        }
                    }
                })
                // 第 5 章聚合算子示例：先按 key 分区，再使用 reduce 进行增量聚合。
                .keyBy(WordCount::getWord)
                .reduce((left, right) -> new WordCount(left.getWord(), left.getCount() + right.getCount()))
                .print();

        env.execute("chapter05-aggregation-demo");
    }
}
