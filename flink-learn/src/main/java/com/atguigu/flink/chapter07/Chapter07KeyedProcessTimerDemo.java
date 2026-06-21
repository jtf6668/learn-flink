package com.atguigu.flink.chapter07;

import com.atguigu.flink.common.bean.Event;
import com.atguigu.flink.common.util.DemoData;
import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.time.Duration;

public class Chapter07KeyedProcessTimerDemo {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        env.fromCollection(DemoData.events())
                .assignTimestampsAndWatermarks(
                        WatermarkStrategy.<com.atguigu.flink.common.bean.Event>forBoundedOutOfOrderness(Duration.ofSeconds(1))
                                .withTimestampAssigner(new SerializableTimestampAssigner<Event>() {
                                    @Override
                                    public long extractTimestamp(Event element, long recordTimestamp) {
                                        return element.getTimestamp();
                                    }
                                })
                )
                .keyBy(Event::getUser)
                .process(new UserInactivityAlertProcess())
                .print();

        env.execute("chapter07-keyed-process-timer-demo");
    }
}
