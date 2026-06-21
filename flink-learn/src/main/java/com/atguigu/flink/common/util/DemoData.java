package com.atguigu.flink.common.util;

import com.atguigu.flink.common.bean.Event;

import java.util.Arrays;
import java.util.List;

public final class DemoData {

    private DemoData() {
    }

    public static List<Event> events() {
        return Arrays.asList(
                new Event("Mary", "./home", 1_000L),
                new Event("Bob", "./cart", 2_000L),
                new Event("Mary", "./prod?id=1", 3_000L),
                new Event("Alice", "./home", 4_500L),
                new Event("Bob", "./pay", 5_000L),
                new Event("Mary", "./cart", 6_500L),
                new Event("Alice", "./prod?id=2", 7_000L),
                new Event("Bob", "./home", 8_000L)
        );
    }

    public static List<String> sentences() {
        return Arrays.asList(
                "flink spark hadoop",
                "flink flink stream",
                "state timer flink",
                "window process state"
        );
    }
}
