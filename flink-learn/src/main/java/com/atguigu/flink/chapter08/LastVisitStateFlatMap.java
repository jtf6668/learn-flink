package com.atguigu.flink.chapter08;

import com.atguigu.flink.common.bean.Event;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.util.Collector;

public class LastVisitStateFlatMap extends RichFlatMapFunction<Event, String> {

    private transient ValueState<String> lastUrlState;

    @Override
    public void open(Configuration parameters) {
        lastUrlState = getRuntimeContext().getState(new ValueStateDescriptor<>("last-url-state", String.class));
    }

    @Override
    public void flatMap(Event value, Collector<String> out) throws Exception {
        String lastUrl = lastUrlState.value();
        out.collect("user=" + value.getUser() + ", lastUrl=" + lastUrl + ", currentUrl=" + value.getUrl());
        lastUrlState.update(value.getUrl());
    }
}
