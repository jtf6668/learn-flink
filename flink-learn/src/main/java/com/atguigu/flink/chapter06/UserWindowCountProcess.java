package com.atguigu.flink.chapter06;

import com.atguigu.flink.common.bean.Event;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

public class UserWindowCountProcess extends ProcessWindowFunction<Event, String, String, TimeWindow> {

    @Override
    public void process(String key, Context context, Iterable<Event> elements, Collector<String> out) {
        long count = 0L;
        for (Event ignored : elements) {
            count++;
        }
        out.collect("user=" + key
                + ", window=[" + context.window().getStart() + "," + context.window().getEnd() + ")"
                + ", count=" + count);
    }
}
