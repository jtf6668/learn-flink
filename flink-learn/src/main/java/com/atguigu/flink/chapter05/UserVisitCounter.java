package com.atguigu.flink.chapter05;

import com.atguigu.flink.common.bean.Event;
import org.apache.flink.api.common.functions.RichMapFunction;

public class UserVisitCounter extends RichMapFunction<Event, String> {

    private transient long count;

    @Override
    public void open(org.apache.flink.configuration.Configuration parameters) {
        count = 0L;
    }

    @Override
    public String map(Event value) {
        // 这里故意使用富函数，便于展示每个并行子任务自己的局部计数状态。
        count++;
        return value.getUser() + " visited " + count + " times in current subtask";
    }
}
