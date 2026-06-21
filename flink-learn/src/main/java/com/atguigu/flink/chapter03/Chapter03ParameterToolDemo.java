package com.atguigu.flink.chapter03;

import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class Chapter03ParameterToolDemo {

    public static void main(String[] args) throws Exception {
        // 第 3 章更偏部署与提交，这里用运行参数模拟“提交作业时附带配置”的典型场景。
        ParameterTool parameterTool = ParameterTool.fromArgs(args);
        String jobName = parameterTool.get("jobName", "chapter03-parameter-tool-demo");
        int parallelism = parameterTool.getInt("parallelism", 1);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(parallelism);
        env.getConfig().setGlobalJobParameters(parameterTool);

        env.fromElements(
                        "jobName=" + jobName,
                        "parallelism=" + parallelism,
                        "runMode=local-demo"
                )
                .print();

        env.execute(jobName);
    }
}
