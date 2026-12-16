package ru.kemsu.streaming;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import java.time.Instant;
import java.time.ZoneOffset;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

public class EventValidator extends ProcessFunction<String, EventModels.ClickEvent> {

    public static final OutputTag<String> DLQ_TAG = new OutputTag<String>("dlq-events") {};
    private static final Set<String> VALID_TYPES = Set.of("view", "cart", "purchase");

    private transient ObjectMapper mapper;
    private transient Counter validCounter;
    private transient Counter dlqCounter;

    @Override
    public void open(Configuration parameters) {
        mapper = new ObjectMapper();
        validCounter = getRuntimeContext().getMetricGroup().counter("validated_events_total");
        dlqCounter = getRuntimeContext().getMetricGroup().counter("dlq_events_total");
    }

    @Override
    public void processElement(String raw, Context ctx, Collector<EventModels.ClickEvent> out) {
        try {
            JsonNode node = mapper.readTree(raw);
            if (node == null || !node.isObject()) {
                emitDlq(ctx, raw, "not_json_object");
                return;
            }
            String eventId = textOrEmpty(node, "event_id");
            String eventType = textOrEmpty(node, "event_type");
            long userId = node.path("user_id").asLong(-1L);
            long productId = node.path("product_id").asLong(-1L);
            double price = node.path("price").asDouble(-1.0);
            long eventTimeMs = node.path("event_time_ms").asLong(-1L);

            if (eventId.isEmpty() || !VALID_TYPES.contains(eventType)
                    || userId <= 0 || productId <= 0 || !Double.isFinite(price) || price <= 0.0
                    || eventTimeMs <= 0) {
                emitDlq(ctx, raw, "schema_or_domain_validation_failed");
                return;
            }

            EventModels.ClickEvent ev = new EventModels.ClickEvent();
            ev.eventId = eventId;
            ev.userId = userId;
            ev.productId = productId;
            ev.eventType = eventType;
            ev.price = price;
            ev.eventTimeMs = eventTimeMs;
            ev.sentTsMs = node.path("sent_ts_ms").asLong(System.currentTimeMillis());
            ev.userSession = textOrEmpty(node, "user_session");
            ev.categoryCode = textOrEmpty(node, "category_code");
            ev.brand = textOrEmpty(node, "brand");
            ev.useCache = node.path("use_cache").asBoolean(true);
            if (node.has("hour") && node.get("hour").isNumber()) {
                ev.hour = node.get("hour").asDouble();
            } else {
                ev.hour = Instant.ofEpochMilli(eventTimeMs).atZone(ZoneOffset.UTC).getHour();
            }

            validCounter.inc();
            out.collect(ev);
        } catch (Exception ex) {
            emitDlq(ctx, raw, "json_parse_error:" + ex.getClass().getSimpleName());
        }
    }

    private void emitDlq(Context ctx, String raw, String reason) {
        dlqCounter.inc();
        try {
            Map<String, Object> record = new LinkedHashMap<>();
            record.put("reason", reason);
            record.put("ingested_ts_ms", System.currentTimeMillis());
            record.put("payload", raw);
            ctx.output(DLQ_TAG, mapper.writeValueAsString(record));
        } catch (Exception ignored) {
            ctx.output(DLQ_TAG, "{\"reason\":\"" + reason + "\"}");
        }
    }

    private static String textOrEmpty(JsonNode node, String field) {
        JsonNode child = node.get(field);
        return (child != null && !child.isNull()) ? child.asText("") : "";
    }
}
