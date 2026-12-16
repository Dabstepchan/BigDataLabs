package ru.kemsu.streaming;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

public class InferenceOperator extends KeyedProcessFunction<Long, EventModels.ClickEvent, String> {

    private static final Logger LOG = LoggerFactory.getLogger(InferenceOperator.class);

    private final String modelEndpointUrl;
    private final int maxRetries;
    private final long stateTtlHours;

    private transient ValueState<EventModels.UserSessionState> sessionState;
    private transient MapState<String, Boolean> seenEventIds;
    private transient HttpClient httpClient;
    private transient ObjectMapper mapper;
    private transient Counter processedCounter;
    private transient Counter duplicateCounter;
    private transient Counter modelErrorCounter;
    private transient volatile long lastE2eLatencyMs;
    private transient volatile long lastModelCallMs;

    public InferenceOperator(String modelEndpointUrl, int maxRetries, long stateTtlHours) {
        this.modelEndpointUrl = modelEndpointUrl;
        this.maxRetries = maxRetries;
        this.stateTtlHours = stateTtlHours;
    }

    @Override
    public void open(Configuration parameters) {
        StateTtlConfig ttlCfg = StateTtlConfig.newBuilder(Time.hours(stateTtlHours))
                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                .cleanupFullSnapshot()
                .build();

        ValueStateDescriptor<EventModels.UserSessionState> desc =
                new ValueStateDescriptor<>("user-session-state", EventModels.UserSessionState.class);
        desc.enableTimeToLive(ttlCfg);
        sessionState = getRuntimeContext().getState(desc);

        MapStateDescriptor<String, Boolean> seenDesc =
                new MapStateDescriptor<>("seen-event-ids", String.class, Boolean.class);
        seenDesc.enableTimeToLive(ttlCfg);
        seenEventIds = getRuntimeContext().getMapState(seenDesc);

        httpClient = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(Duration.ofMillis(500))
                .build();
        mapper = new ObjectMapper();

        processedCounter = getRuntimeContext().getMetricGroup().counter("scored_events_total");
        duplicateCounter = getRuntimeContext().getMetricGroup().counter("dedup_skipped_total");
        modelErrorCounter = getRuntimeContext().getMetricGroup().counter("model_call_errors_total");
        getRuntimeContext().getMetricGroup().gauge("last_e2e_latency_ms", (Gauge<Long>) () -> lastE2eLatencyMs);
        getRuntimeContext().getMetricGroup().gauge("last_model_call_ms", (Gauge<Long>) () -> lastModelCallMs);
    }

    @Override
    public void processElement(EventModels.ClickEvent ev, Context ctx, Collector<String> out) throws Exception {
        if (Boolean.TRUE.equals(seenEventIds.get(ev.eventId))) {
            duplicateCounter.inc();
            return;
        }
        seenEventIds.put(ev.eventId, Boolean.TRUE);

        EventModels.UserSessionState st = sessionState.value();
        if (st == null) {
            st = new EventModels.UserSessionState();
        }
        if (st.lastSession == null || !st.lastSession.equals(ev.userSession)) {
            st.eventCount = 1L;
            st.lastSession = ev.userSession;
        } else {
            st.eventCount += 1L;
        }
        st.lastPrice = ev.price;
        st.lastEventTimeMs = Math.max(st.lastEventTimeMs, ev.eventTimeMs);
        sessionState.update(st);

        Map<String, Object> reqBody = new LinkedHashMap<>();
        reqBody.put("event_id", ev.eventId);
        reqBody.put("user_id", ev.userId);
        reqBody.put("product_id", ev.productId);
        reqBody.put("price", ev.price);
        reqBody.put("hour", ev.hour);
        reqBody.put("session_velocity", (double) st.eventCount);
        reqBody.put("use_cache", ev.useCache);

        String reqJson = mapper.writeValueAsString(reqBody);
        long tCallStart = System.nanoTime();
        JsonNode pred = callModelWithRetry(reqJson);
        lastModelCallMs = (System.nanoTime() - tCallStart) / 1_000_000L;

        long nowMs = System.currentTimeMillis();
        long e2eMs = Math.max(0L, nowMs - ev.sentTsMs);
        lastE2eLatencyMs = e2eMs;

        Map<String, Object> result = new LinkedHashMap<>();
        result.put("event_id", ev.eventId);
        result.put("user_id", ev.userId);
        result.put("product_id", ev.productId);
        result.put("event_type", ev.eventType);
        result.put("price", ev.price);
        result.put("session_velocity", st.eventCount);
        result.put("score", pred != null ? pred.path("score").asDouble(0.02) : 0.02);
        result.put("model_version", pred != null ? pred.path("model_version").asText("fallback") : "fallback");
        result.put("is_cold_user", pred != null && pred.path("is_cold_user").asBoolean(false));
        result.put("inference_ms", pred != null ? pred.path("inference_ms").asDouble(-1.0) : -1.0);
        result.put("sent_ts_ms", ev.sentTsMs);
        result.put("processed_ts_ms", nowMs);
        result.put("e2e_latency_ms", e2eMs);

        processedCounter.inc();
        out.collect(mapper.writeValueAsString(result));
    }

    private JsonNode callModelWithRetry(String bodyJson) {
        long backoffMs = 15L;
        for (int attempt = 1; attempt <= maxRetries; attempt++) {
            try {
                HttpRequest req = HttpRequest.newBuilder()
                        .uri(URI.create(modelEndpointUrl))
                        .timeout(Duration.ofMillis(800))
                        .header("Content-Type", "application/json")
                        .POST(HttpRequest.BodyPublishers.ofString(bodyJson))
                        .build();
                HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString());
                if (resp.statusCode() >= 200 && resp.statusCode() < 300) {
                    return mapper.readTree(resp.body());
                }
                LOG.warn("Model server HTTP {} on attempt {}", resp.statusCode(), attempt);
            } catch (Exception ex) {
                LOG.warn("Model server call failed on attempt {}: {}", attempt, ex.getMessage());
            }
            if (attempt < maxRetries) {
                try {
                    Thread.sleep(backoffMs);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                }
                backoffMs *= 2L;
            }
        }
        modelErrorCounter.inc();
        return null;
    }
}
