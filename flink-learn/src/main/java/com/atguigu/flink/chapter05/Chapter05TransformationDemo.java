package com.atguigu.flink.chapter05;

import com.atguigu.flink.common.bean.Event;
import com.atguigu.flink.common.util.DemoData;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class Chapter05TransformationDemo {

    public static void main(String[] args) throws Exception {
        // 第 5 章重点是 DataStream API 的基础转换。
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        DataStream<Event> eventStream = env.fromCollection(DemoData.events());

        // 通过 map / filter / union / keyBy 等转换串起一条典型处理链路。
        DataStream<Event> filteredStream = eventStream
                .filter(event -> event.getUrl().contains("home") || event.getUrl().contains("cart"));

        eventStream
                .map(event -> event.getUser() + " -> " + event.getUrl())
                .union(filteredStream.map(event -> "filtered:" + event.getUser() + " -> " + event.getUrl()))
                .print("union");

        filteredStream
                .map(event -> event.getUser() + "," + 1)
                .returns(String.class)
                .print("mapped");

        eventStream
                .keyBy(Event::getUser)
                .map(new UserVisitCounter())
                .print("count");

        env.execute("chapter05-transformation-demo");
    }
}
