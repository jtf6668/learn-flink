package com.atguigu.flink.chapter09;

import com.atguigu.flink.common.bean.Event;
import com.atguigu.flink.common.util.DemoData;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.runtime.state.hashmap.HashMapStateBackend;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.io.File;

public class Chapter09CheckpointDemo {

    public static void main(String[] args) throws Exception {
        // 第 9 章重点是检查点和容错配置，这里采用本地目录作为演示用 checkpoint 存储。
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        env.enableCheckpointing(5_000L, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(500L);
        env.getCheckpointConfig().setCheckpointTimeout(60_000L);
        env.getCheckpointConfig().setMaxConcurrentCheckpoints(1);
        env.getCheckpointConfig().enableExternalizedCheckpoints(
                CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION
        );
        env.setStateBackend(new HashMapStateBackend());
        env.getCheckpointConfig().setCheckpointStorage(new File("checkpoints").toURI().toString());

        env.fromCollection(DemoData.events())
                .assignTimestampsAndWatermarks(WatermarkStrategy.noWatermarks())
                .keyBy(Event::getUser)
                .process(new CheckpointStateProcess())
                .print();

        env.execute("chapter09-checkpoint-demo");
    }
}
