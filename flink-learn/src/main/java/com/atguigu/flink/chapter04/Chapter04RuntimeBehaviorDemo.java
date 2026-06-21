package com.atguigu.flink.chapter04;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class Chapter04RuntimeBehaviorDemo {

    public static void main(String[] args) throws Exception {
        // 第 4 章运行时架构更偏原理，这里用并行度、任务链和 slot group 演示可观察的运行时行为。
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);

        env.fromElements("flink", "runtime", "architecture", "demo")
                .name("source")
                .map(value -> value + "-mapped")
                .name("map-task")
                .slotSharingGroup("analytics")
                // 主动打断任务链，便于在 Web UI 或日志中观察独立算子边界。
                .disableChaining()
                .filter(value -> value.length() > 6)
                .name("filter-task")
                .slotSharingGroup("analytics")
                .print()
                .name("sink");

        env.execute("chapter04-runtime-behavior-demo");
    }
}
