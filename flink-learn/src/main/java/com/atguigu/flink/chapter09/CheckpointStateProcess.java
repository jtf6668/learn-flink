package com.atguigu.flink.chapter09;

import com.atguigu.flink.common.bean.Event;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

public class CheckpointStateProcess extends KeyedProcessFunction<String, Event, String> {

    private transient ValueState<Long> visitCountState;

    @Override
    public void open(Configuration parameters) {
        visitCountState = getRuntimeContext().getState(new ValueStateDescriptor<>("visit-count-state", Long.class));
    }

    @Override
    public void processElement(Event value, Context ctx, Collector<String> out) throws Exception {
        Long count = visitCountState.value();
        long newCount = count == null ? 1L : count + 1L;
        visitCountState.update(newCount);

        // 这里的状态会被 checkpoint 周期性持久化，用于故障恢复后的继续处理。
        out.collect("user=" + value.getUser() + ", checkpointedCount=" + newCount);
    }
}
