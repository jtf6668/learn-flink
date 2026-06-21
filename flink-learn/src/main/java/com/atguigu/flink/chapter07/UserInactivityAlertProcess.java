package com.atguigu.flink.chapter07;

import com.atguigu.flink.common.bean.Event;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

public class UserInactivityAlertProcess extends KeyedProcessFunction<String, Event, String> {

    private transient ValueState<Long> timerState;

    @Override
    public void open(Configuration parameters) {
        timerState = getRuntimeContext().getState(new ValueStateDescriptor<>("timer-state", Long.class));
    }

    @Override
    public void processElement(Event value, Context ctx, Collector<String> out) throws Exception {
        out.collect("event => " + value);

        Long currentTimer = timerState.value();
        if (currentTimer != null) {
            ctx.timerService().deleteEventTimeTimer(currentTimer);
        }

        // 每次收到当前用户的新事件，就重新注册一个“3 秒后无新事件”的定时器。
        long newTimer = value.getTimestamp() + 3_000L;
        ctx.timerService().registerEventTimeTimer(newTimer);
        timerState.update(newTimer);
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<String> out) throws Exception {
        out.collect("alert => user=" + ctx.getCurrentKey() + " inactive until " + timestamp);
        timerState.clear();
    }
}
