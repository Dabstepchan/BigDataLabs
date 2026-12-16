package ru.kemsu.streaming;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

import java.util.LinkedHashMap;
import java.util.Map;

public final class WindowAggregator {

    private WindowAggregator() {}

    public static class UserWindowAgg
            implements AggregateFunction<EventModels.ClickEvent, EventModels.WindowAccumulator, EventModels.WindowAccumulator> {

        @Override
        public EventModels.WindowAccumulator createAccumulator() {
            return new EventModels.WindowAccumulator();
        }

        @Override
        public EventModels.WindowAccumulator add(EventModels.ClickEvent ev, EventModels.WindowAccumulator acc) {
            acc.userId = ev.userId;
            acc.eventCount += 1;
            if ("cart".equals(ev.eventType) || "purchase".equals(ev.eventType)) {
                acc.cartCount += 1;
            }
            acc.totalPrice += ev.price;
            acc.minEventTimeMs = Math.min(acc.minEventTimeMs, ev.eventTimeMs);
            acc.maxEventTimeMs = Math.max(acc.maxEventTimeMs, ev.eventTimeMs);
            return acc;
        }

        @Override
        public EventModels.WindowAccumulator getResult(EventModels.WindowAccumulator acc) {
            return acc;
        }

        @Override
        public EventModels.WindowAccumulator merge(EventModels.WindowAccumulator a, EventModels.WindowAccumulator b) {
            a.eventCount += b.eventCount;
            a.cartCount += b.cartCount;
            a.totalPrice += b.totalPrice;
            a.minEventTimeMs = Math.min(a.minEventTimeMs, b.minEventTimeMs);
            a.maxEventTimeMs = Math.max(a.maxEventTimeMs, b.maxEventTimeMs);
            return a;
        }
    }

    public static class WindowJsonEmitter
            extends ProcessWindowFunction<EventModels.WindowAccumulator, String, Long, TimeWindow> {

        private static final ObjectMapper MAPPER = new ObjectMapper();

        @Override
        public void process(Long userId, Context ctx, Iterable<EventModels.WindowAccumulator> items, Collector<String> out)
                throws Exception {
            EventModels.WindowAccumulator acc = items.iterator().next();
            Map<String, Object> doc = new LinkedHashMap<>();
            doc.put("user_id", userId);
            doc.put("window_start_ms", ctx.window().getStart());
            doc.put("window_end_ms", ctx.window().getEnd());
            doc.put("event_count", acc.eventCount);
            doc.put("cart_or_purchase_count", acc.cartCount);
            doc.put("avg_price", acc.eventCount > 0 ? Math.round((acc.totalPrice / acc.eventCount) * 100.0) / 100.0 : 0.0);
            doc.put("emitted_ts_ms", System.currentTimeMillis());
            out.collect(MAPPER.writeValueAsString(doc));
        }
    }
}
