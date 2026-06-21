package com.atguigu.flink.chapter06;

import com.atguigu.flink.common.bean.Event;
import com.atguigu.flink.common.util.DemoData;
import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;

import java.time.Duration;

public class Chapter06EventTimeWindowDemo {

    public static void main(String[] args) throws Exception {
        // 第 6 章重点是事件时间和窗口计算。
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        env.fromCollection(DemoData.events())
                // 为每条事件分配事件时间戳，并生成允许 1 秒乱序的水位线。
                .assignTimestampsAndWatermarks(
                        WatermarkStrategy.<Event>forBoundedOutOfOrderness(Duration.ofSeconds(1))
                                .withTimestampAssigner(new SerializableTimestampAssigner<Event>() {
                                    @Override
                                    public long extractTimestamp(Event element, long recordTimestamp) {
                                        return element.getTimestamp();
                                    }
                                })
                )
                .keyBy(Event::getUser)
                // 使用 5 秒滚动事件时间窗口，观察窗口聚合的结果。
                .window(TumblingEventTimeWindows.of(Time.seconds(5)))
                .process(new UserWindowCountProcess())
                .print();

        env.execute("chapter06-event-time-window-demo");
    }
}
