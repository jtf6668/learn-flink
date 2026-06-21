package com.atguigu.flink.chapter07;

import com.atguigu.flink.common.bean.Event;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

public class RouteProcessFunction extends ProcessFunction<Event, String> {

    private final OutputTag<String> sideOutputTag;

    public RouteProcessFunction(OutputTag<String> sideOutputTag) {
        this.sideOutputTag = sideOutputTag;
    }

    @Override
    public void processElement(Event value, Context ctx, Collector<String> out) {
        // 将购物车事件分流到侧输出，其余事件走主流。
        if (value.getUrl().contains("cart")) {
            ctx.output(sideOutputTag, "side-output => " + value);
        } else {
            out.collect("main-output => " + value);
        }
    }
}
