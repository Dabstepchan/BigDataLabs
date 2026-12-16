package ru.kemsu.streaming;

import java.io.Serializable;

public final class EventModels {

    private EventModels() {}

    public static class ClickEvent implements Serializable {
        public String eventId;
        public long userId;
        public long productId;
        public String eventType;
        public double price;
        public long eventTimeMs;
        public long sentTsMs;
        public double hour;
        public String userSession;
        public String categoryCode;
        public String brand;
        public boolean useCache = true;

        public ClickEvent() {}
    }

    public static class UserSessionState implements Serializable {
        public long eventCount;
        public double lastPrice;
        public long lastEventTimeMs;
        public String lastSession;

        public UserSessionState() {}
    }

    public static class WindowAccumulator implements Serializable {
        public long userId;
        public long eventCount;
        public long cartCount;
        public double totalPrice;
        public long minEventTimeMs = Long.MAX_VALUE;
        public long maxEventTimeMs = Long.MIN_VALUE;

        public WindowAccumulator() {}
    }
}
