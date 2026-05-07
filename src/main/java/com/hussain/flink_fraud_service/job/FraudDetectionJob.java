package com.hussain.flink_fraud_service.job;

import com.hussain.flink_fraud_service.dto.FraudEvent;
import com.hussain.flink_fraud_service.dto.OrderRequestEvent;
import com.hussain.flink_fraud_service.function.FraudProcessWindowFunction;
import com.hussain.flink_fraud_service.utility.FraudEventToJsonMapFunction;
import com.hussain.flink_fraud_service.utility.KafkaToOrderMapFunction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;

import java.util.Properties;

public class FraudDetectionJob {

    public static void main(String[] args) throws Exception {

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // 1. Read from my_topic
        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers("localhost:9092")
                .setTopics("my_topic")
                .setGroupId("flink-fraud-group")
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStream<OrderRequestEvent> orders = env
                .fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka Source")
                .map(new KafkaToOrderMapFunction());

        // 2. Filter SUCCESS messages and detect 3 in 1 minute
        DataStream<FraudEvent> fraudStream = orders
                .filter(order -> "SUCCESS".equalsIgnoreCase(order.getPaymentStatus()))
                .keyBy(OrderRequestEvent::getUsername)
                .window(TumblingProcessingTimeWindows.of(Time.minutes(1)))
                .process(new FraudProcessWindowFunction());

        // 3. Write to fraud_topic
        KafkaSink<String> sink = KafkaSink.<String>builder()
                .setBootstrapServers("localhost:9092")
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.builder()
                                .setTopic("fraud_topic")
                                .setValueSerializationSchema(new SimpleStringSchema())
                                .build()
                )
                .build();

        fraudStream
                .map(new FraudEventToJsonMapFunction())
                .sinkTo(sink);

        // 4. Execute
        env.execute("Fraud Detection Job");
    }
}