package com.atguigu.flink.chapter08;

import com.atguigu.flink.common.bean.Event;
import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.configuration.Configuration;

public class UrlCountWithMapState extends RichMapFunction<Event, String> {

    private transient MapState<String, Long> urlCountState;

    @Override
    public void open(Configuration parameters) {
        urlCountState = getRuntimeContext().getMapState(
                new MapStateDescriptor<>("url-count-state", String.class, Long.class)
        );
    }

    @Override
    public String map(Event value) throws Exception {
        Long count = urlCountState.get(value.getUrl());
        long newCount = count == null ? 1L : count + 1L;
        urlCountState.put(value.getUrl(), newCount);
        return "user=" + value.getUser() + ", url=" + value.getUrl() + ", count=" + newCount;
    }
}
