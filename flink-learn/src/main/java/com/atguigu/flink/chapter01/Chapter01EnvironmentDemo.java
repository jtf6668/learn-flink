package com.atguigu.flink.chapter01;

import com.atguigu.flink.common.util.DemoData;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class Chapter01EnvironmentDemo {

    public static void main(String[] args) throws Exception {
        // 创建 Flink 流处理执行环境，这是所有 DataStream 程序的入口。
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        // 使用内存集合构造一个最小数据流，便于快速验证环境是否可用。
        DataStream<String> stream = env.fromCollection(DemoData.sentences());

        // 这里用最基础的 map 和 print 演示 Flink 的流式处理模型。
        stream.map(String::toUpperCase).print();

        // 显式触发作业执行，未调用 execute 时前面的转换都不会真正运行。
        env.execute("chapter01-environment-demo");
    }
}
