package com.topview.orderlog.calculateandrank;

import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.RichSourceFunction;

import java.io.BufferedReader;
import java.io.FileReader;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.text.ParseException;
import java.text.SimpleDateFormat;
import java.time.Duration;

public class CalculateAndRank {

    private static final SimpleDateFormat TIME_FORMAT = new SimpleDateFormat("dd/MM/yyyy HH:mm:ss");

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(1);

        DataStream<OrderMessage> sourceStream = env.addSource(new OrderSource());

        DataStream<OrderMessage> stream = sourceStream.assignTimestampsAndWatermarks(
                WatermarkStrategy.<OrderMessage>forBoundedOutOfOrderness(Duration.ofSeconds(2))
                        .withTimestampAssigner(new SerializableTimestampAssigner<OrderMessage>() {
                            @Override
                            public long extractTimestamp(OrderMessage element, long recordTimestamp) {
                                try {
                                    return TIME_FORMAT.parse(element.getTime()).getTime();
                                } catch (ParseException e) {
                                    throw new RuntimeException("解析订单时间失败: " + element.getTime(), e);
                                }
                            }
                        })
        );

        KeyedStream<OrderMessage, String> keyedStream = stream.keyBy(OrderMessage::getCustomerId);

        // 统计订单总数，金额
        Calculate.calculate(keyedStream).print("calculate");
        // 金额top排名
        Rank.rank(keyedStream).print("rank");

        env.execute("order-log-calculate-and-rank");
    }

    public static class OrderSource extends RichSourceFunction<OrderMessage> {

        private volatile boolean running = true;

        @Override
        public void run(SourceContext<OrderMessage> ctx) throws Exception {
            String inputPath = "input/order.txt";
            try (BufferedReader reader = new BufferedReader(new FileReader(inputPath))) {
                String line;
                while (running && (line = reader.readLine()) != null) {
                    String[] parts = line.split(",");
                    if (parts.length < 4) {
                        continue;
                    }
                    ctx.collect(new OrderMessage(
                            Double.parseDouble(parts[0].trim()),
                            parts[1].trim(),
                            parts[2].trim(),
                            parts[3].trim()
                    ));
                }
            }
        }

        @Override
        public void cancel() {
            running = false;
        }
    }

    public static class MySQLSource extends RichSourceFunction<OrderMessage> {

        private volatile boolean running = true;
        private Connection connection;
        private PreparedStatement preparedStatement;

        @Override
        public void open(org.apache.flink.configuration.Configuration parameters) throws Exception {
            Class.forName("com.mysql.jdbc.Driver");
            connection = DriverManager.getConnection(
                    "jdbc:mysql://localhost:3306/order?serverTimezone=GMT%2B8&useSSL=false",
                    "root",
                    "123456"
            );
            preparedStatement = connection.prepareStatement(
                    "select aaa, userid, gross, orderTime from t_order"
            );
        }

        @Override
        public void run(SourceContext<OrderMessage> ctx) throws Exception {
            while (running) {
                ResultSet resultSet = preparedStatement.executeQuery();
                while (resultSet.next()) {
                    ctx.collect(new OrderMessage(
                            Double.parseDouble(resultSet.getString("gross")),
                            resultSet.getString("userid"),
                            resultSet.getString("aaa"),
                            resultSet.getString("orderTime")
                    ));
                }
                running = false;
            }
        }

        @Override
        public void cancel() {
            running = false;
        }

        @Override
        public void close() throws Exception {
            if (preparedStatement != null) {
                preparedStatement.close();
            }
            if (connection != null) {
                connection.close();
            }
        }
    }
}
