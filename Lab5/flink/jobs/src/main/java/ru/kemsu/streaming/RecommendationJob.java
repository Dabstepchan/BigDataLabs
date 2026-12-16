package ru.kemsu.streaming;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.time.Time;
import org.apache.flink.util.OutputTag;

import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

public class RecommendationJob {

    private static final OutputTag<EventModels.ClickEvent> LATE_TAG =
            new OutputTag<EventModels.ClickEvent>("late-data") {};

    public static void main(String[] args) throws Exception {
        String brokers = envOrDefault("KAFKA_BOOTSTRAP", "redpanda:9092");
        String modelUrl = envOrDefault("MODEL_SERVER_URL", "http://model-server:8000/predict");
        int parallelism = Integer.parseInt(envOrDefault("FLINK_PARALLELISM", "2"));
        long watermarkSec = Long.parseLong(envOrDefault("WATERMARK_DELAY_SEC", "5"));
        long windowSec = Long.parseLong(envOrDefault("WINDOW_SIZE_SEC", "10"));
        long allowedLatenessSec = Long.parseLong(envOrDefault("ALLOWED_LATENESS_SEC", "15"));
        long stateTtlHours = Long.parseLong(envOrDefault("STATE_TTL_HOURS", "24"));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(parallelism);

        DataStream<String> rawStream = env.fromSource(
                KafkaConnectorFactory.createStringSource(brokers, "clickstream-events", "flink-reco-streaming"),
                WatermarkStrategy.noWatermarks(),
                "RedpandaClickstreamSource"
        );

        SingleOutputStreamOperator<EventModels.ClickEvent> validated = rawStream
                .process(new EventValidator())
                .name("ValidateAndRouteDLQ");

        validated.getSideOutput(EventValidator.DLQ_TAG)
                .sinkTo(KafkaConnectorFactory.createStringSink(brokers, "dlq-events"))
                .name("DlqKafkaSink");

        WatermarkStrategy<EventModels.ClickEvent> wmStrategy = WatermarkStrategy
                .<EventModels.ClickEvent>forBoundedOutOfOrderness(Duration.ofSeconds(watermarkSec))
                .withTimestampAssigner((SerializableTimestampAssigner<EventModels.ClickEvent>) (ev, prev) -> ev.eventTimeMs)
                .withIdleness(Duration.ofSeconds(3));

        DataStream<EventModels.ClickEvent> timedEvents = validated
                .assignTimestampsAndWatermarks(wmStrategy)
                .name("AssignEventTimeWatermarks");

        // Ветка 1: stateful online ML-инференс в реальном времени
        timedEvents
                .keyBy(ev -> ev.userId)
                .process(new InferenceOperator(modelUrl, 3, stateTtlHours))
                .name("StatefulOnlineInference")
                .sinkTo(KafkaConnectorFactory.createStringSink(brokers, "recommendations"))
                .name("RecommendationsKafkaSink");

        // Ветка 2: оконная агрегация с обработкой late-arriving данных
        SingleOutputStreamOperator<String> windowed = timedEvents
                .keyBy(ev -> ev.userId)
                .window(TumblingEventTimeWindows.of(Time.seconds(windowSec)))
                .allowedLateness(Time.seconds(allowedLatenessSec))
                .sideOutputLateData(LATE_TAG)
                .aggregate(new WindowAggregator.UserWindowAgg(), new WindowAggregator.WindowJsonEmitter())
                .name("UserTumblingWindowAgg");

        windowed.sinkTo(KafkaConnectorFactory.createStringSink(brokers, "window-aggregations"))
                .name("WindowAggKafkaSink");

        windowed.getSideOutput(LATE_TAG)
                .map(ev -> {
                    ObjectMapper mapper = new ObjectMapper();
                    Map<String, Object> doc = new LinkedHashMap<>();
                    doc.put("event_id", ev.eventId);
                    doc.put("user_id", ev.userId);
                    doc.put("product_id", ev.productId);
                    doc.put("price", ev.price);
                    doc.put("event_time_ms", ev.eventTimeMs);
                    doc.put("routed_late_ts_ms", System.currentTimeMillis());
                    return mapper.writeValueAsString(doc);
                })
                .name("FormatLateEvents")
                .sinkTo(KafkaConnectorFactory.createStringSink(brokers, "late-events"))
                .name("LateEventsKafkaSink");

        env.execute("BigData Lab5 Real-Time Recommendation Pipeline");
    }

    private static String envOrDefault(String key, String fallback) {
        String val = System.getenv(key);
        return (val != null && !val.isBlank()) ? val : fallback;
    }
}
