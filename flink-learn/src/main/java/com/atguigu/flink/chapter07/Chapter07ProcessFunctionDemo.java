package com.atguigu.flink.chapter07;

import com.atguigu.flink.common.util.DemoData;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.OutputTag;

public class Chapter07ProcessFunctionDemo {

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        OutputTag<String> sideOutputTag = new OutputTag<String>("cart-side-output") {
        };

        SingleOutputStreamOperator<String> mainStream = env.fromCollection(DemoData.events())
                // process 函数可以同时访问元素、上下文和侧输出流。
                .process(new RouteProcessFunction(sideOutputTag));

        mainStream.print("main");
        mainStream.getSideOutput(sideOutputTag).print("side");

        env.execute("chapter07-process-function-demo");
    }
}
