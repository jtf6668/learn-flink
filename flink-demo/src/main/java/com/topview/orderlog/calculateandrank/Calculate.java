package com.topview.orderlog.calculateandrank;

import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.java.tuple.Tuple2;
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
import java.text.SimpleDateFormat;
import java.util.Date;

public class Calculate {

    public static SingleOutputStreamOperator<ResultMessage> calculate(
            KeyedStream<OrderMessage, String> keyedStream) {
        return keyedStream
                // 按天汇总每个客户的订单数和订单总金额。
                .window(TumblingEventTimeWindows.of(Time.days(1), Time.hours(-8)))
                .allowedLateness(Time.days(1))
                .aggregate(new SumAggregate(), new SumWindowResult());
    }

    public static void sinkToMySql(DataStream<ResultMessage> stream) {
        stream.addSink(JdbcSink.sink(
                "insert into t_calculate (customer_id, count, amount, start_time, end_time) " +
                        "values (?, ?, ?, ?, ?) " +
                        "on duplicate key update count = values(count), amount = values(amount)",
                new JdbcStatementBuilder<ResultMessage>() {
                    @Override
                    public void accept(PreparedStatement statement, ResultMessage result) throws SQLException {
                        statement.setString(1, result.getCustomerId());
                        statement.setLong(2, result.getHourSumCount());
                        statement.setDouble(3, result.getHourSumAmount());
                        statement.setString(4, result.getStartTime());
                        statement.setString(5, result.getEndTime());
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

    public static class SumAggregate implements AggregateFunction<OrderMessage, Tuple2<Double, Long>, Tuple2<Double, Long>> {

        @Override
        public Tuple2<Double, Long> createAccumulator() {
            return Tuple2.of(0D, 0L);
        }

        @Override
        public Tuple2<Double, Long> add(OrderMessage value, Tuple2<Double, Long> accumulator) {
            return Tuple2.of(accumulator.f0 + value.getAmount(), accumulator.f1 + 1);
        }

        @Override
        public Tuple2<Double, Long> getResult(Tuple2<Double, Long> accumulator) {
            return accumulator;
        }

        @Override
        public Tuple2<Double, Long> merge(Tuple2<Double, Long> a, Tuple2<Double, Long> b) {
            return Tuple2.of(a.f0 + b.f0, a.f1 + b.f1);
        }
    }

    public static class SumWindowResult extends ProcessWindowFunction<Tuple2<Double, Long>, ResultMessage, String, TimeWindow> {

        private final SimpleDateFormat format = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");

        @Override
        public void process(
                String customerId,
                Context context,
                Iterable<Tuple2<Double, Long>> elements,
                Collector<ResultMessage> out) {
            Tuple2<Double, Long> result = elements.iterator().next();
            String start = format.format(new Date(context.window().getStart()));
            String end = format.format(new Date(context.window().getEnd()));
            out.collect(new ResultMessage(customerId, result.f1, result.f0, start, end));
        }
    }
}
