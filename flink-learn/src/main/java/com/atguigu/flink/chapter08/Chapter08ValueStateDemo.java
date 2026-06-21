package com.atguigu.flink.chapter08;

import com.atguigu.flink.common.bean.Event;
import com.atguigu.flink.common.util.DemoData;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class Chapter08ValueStateDemo {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        env.fromCollection(DemoData.events())
                .keyBy(Event::getUser)
                // 使用 Keyed State 记录每个用户最近一次访问的 URL。
                .flatMap(new LastVisitStateFlatMap())
                .print();

        env.execute("chapter08-value-state-demo");
    }
}
