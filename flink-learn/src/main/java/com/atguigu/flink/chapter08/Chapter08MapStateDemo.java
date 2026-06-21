package com.atguigu.flink.chapter08;

import com.atguigu.flink.common.bean.Event;
import com.atguigu.flink.common.util.DemoData;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class Chapter08MapStateDemo {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        env.fromCollection(DemoData.events())
                .keyBy(Event::getUser)
                // 用 MapState 记录当前用户访问过的 URL 次数。
                .map(new UrlCountWithMapState())
                .print();

        env.execute("chapter08-map-state-demo");
    }
}
