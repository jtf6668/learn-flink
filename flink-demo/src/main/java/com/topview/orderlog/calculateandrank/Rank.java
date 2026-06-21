package com.topview.orderlog.calculateandrank;

import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.connector.jdbc.JdbcConnectionOptions;
import org.apache.flink.connector.jdbc.JdbcExecutionOptions;
import org.apache.flink.connector.jdbc.JdbcSink;
import org.apache.flink.connector.jdbc.JdbcStatementBuilder;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;

public class Rank {

    public static SingleOutputStreamOperator<RankMessage> rank(
            KeyedStream<OrderMessage, String> keyedStream) {
        return keyedStream
                // 这里按天汇总并取当前客户订单金额前三名。
                .window(TumblingEventTimeWindows.of(Time.days(1), Time.hours(-8)))
                .aggregate(new TopOrderAggregate(), new TopOrderWindowResult());
    }

    public static void sinkToMySql(DataStream<RankMessage> stream) {
        stream.addSink(JdbcSink.sink(
                "insert into t_rank (customer_id, first_amount, first_time, second_amount, second_time, third_amount, third_time) " +
                        "values (?, ?, ?, ?, ?, ?, ?) " +
                        "on duplicate key update " +
                        "first_amount = values(first_amount), first_time = values(first_time), " +
                        "second_amount = values(second_amount), second_time = values(second_time), " +
                        "third_amount = values(third_amount), third_time = values(third_time)",
                new JdbcStatementBuilder<RankMessage>() {
                    @Override
                    public void accept(PreparedStatement statement, RankMessage value) throws SQLException {
                        statement.setString(1, value.getCustomerId());
                        statement.setDouble(2, value.getTheFirstAmount());
                        statement.setString(3, value.getTheFirstTime());
                        statement.setDouble(4, value.getTheSecondAmount());
                        statement.setString(5, value.getTheSecondTime());
                        statement.setDouble(6, value.getTheThirdAmount());
                        statement.setString(7, value.getTheThirdTime());
                    }
                },
                JdbcExecutionOptions.builder()
                        .withBatchSize(1)
                        .build(),
                new JdbcConnectionOptions.JdbcConnectionOptionsBuilder()
                        .withUrl("jdbc:mysql://localhost:3306/topview")
                        .withDriverName("com.mysql.jdbc.Driver")
                        .withUsername("root")
                        .withPassword("123456")
                        .build()
        ));
    }

    public static class TopOrderAggregate implements AggregateFunction<OrderMessage, List<OrderMessage>, List<OrderMessage>> {

        @Override
        public List<OrderMessage> createAccumulator() {
            return new ArrayList<>();
        }

        @Override
        public List<OrderMessage> add(OrderMessage value, List<OrderMessage> accumulator) {
            accumulator.add(value);
            accumulator.sort(Comparator.comparing(OrderMessage::getAmount).reversed());
            if (accumulator.size() > 3) {
                accumulator.remove(accumulator.size() - 1);
            }
            return accumulator;
        }

        @Override
        public List<OrderMessage> getResult(List<OrderMessage> accumulator) {
            return accumulator;
        }

        @Override
        public List<OrderMessage> merge(List<OrderMessage> a, List<OrderMessage> b) {
            List<OrderMessage> merged = new ArrayList<>(a);
            merged.addAll(b);
            merged.sort(Comparator.comparing(OrderMessage::getAmount).reversed());
            if (merged.size() > 3) {
                return new ArrayList<>(merged.subList(0, 3));
            }
            return merged;
        }
    }

    public static class TopOrderWindowResult extends ProcessWindowFunction<List<OrderMessage>, RankMessage, String, TimeWindow> {

        @Override
        public void process(String customerId, Context context, Iterable<List<OrderMessage>> elements, Collector<RankMessage> out) {
            List<OrderMessage> topOrders = elements.iterator().next();
            out.collect(new RankMessage(
                    customerId,
                    getAmount(topOrders, 0),
                    getTime(topOrders, 0),
                    getAmount(topOrders, 1),
                    getTime(topOrders, 1),
                    getAmount(topOrders, 2),
                    getTime(topOrders, 2)
            ));
        }

        private Double getAmount(List<OrderMessage> orders, int index) {
            return index < orders.size() ? orders.get(index).getAmount() : 0D;
        }

        private String getTime(List<OrderMessage> orders, int index) {
            return index < orders.size() ? orders.get(index).getTime() : "";
        }
    }
}
