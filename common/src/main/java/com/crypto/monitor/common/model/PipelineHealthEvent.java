package com.crypto.monitor.common.model;

import java.util.Objects;

/**
 * Pipeline health telemetry record emitted by collector or Flink operators to InfluxDB {@code pipeline_health}.
 */
public class PipelineHealthEvent {

    private String symbol;
    private String eventType;
    private String source;
    private long eventTime;
    private Long gapFromId;
    private Long gapToId;
    private Long lateCount;
    private Long reconnectCount;
    private Long staleMs;

    public PipelineHealthEvent() {
    }

    public PipelineHealthEvent(
            String symbol,
            String eventType,
            String source,
            long eventTime,
            Long gapFromId,
            Long gapToId,
            Long lateCount,
            Long reconnectCount,
            Long staleMs) {
        this.symbol = symbol;
        this.eventType = eventType;
        this.source = source;
        this.eventTime = eventTime;
        this.gapFromId = gapFromId;
        this.gapToId = gapToId;
        this.lateCount = lateCount;
        this.reconnectCount = reconnectCount;
        this.staleMs = staleMs;
    }

    public static PipelineHealthEvent lateEvent(
            String symbol,
            String source,
            long eventTime,
            long lateCount,
            long staleMs) {
        return new PipelineHealthEvent(
                symbol,
                "LATE_EVENT",
                source,
                eventTime,
                null,
                null,
                lateCount,
                null,
                staleMs);
    }

    public String getSymbol() {
        return symbol;
    }

    public void setSymbol(String symbol) {
        this.symbol = symbol;
    }

    public String getEventType() {
        return eventType;
    }

    public void setEventType(String eventType) {
        this.eventType = eventType;
    }

    public String getSource() {
        return source;
    }

    public void setSource(String source) {
        this.source = source;
    }

    public long getEventTime() {
        return eventTime;
    }

    public void setEventTime(long eventTime) {
        this.eventTime = eventTime;
    }

    public Long getGapFromId() {
        return gapFromId;
    }

    public void setGapFromId(Long gapFromId) {
        this.gapFromId = gapFromId;
    }

    public Long getGapToId() {
        return gapToId;
    }

    public void setGapToId(Long gapToId) {
        this.gapToId = gapToId;
    }

    public Long getLateCount() {
        return lateCount;
    }

    public void setLateCount(Long lateCount) {
        this.lateCount = lateCount;
    }

    public Long getReconnectCount() {
        return reconnectCount;
    }

    public void setReconnectCount(Long reconnectCount) {
        this.reconnectCount = reconnectCount;
    }

    public Long getStaleMs() {
        return staleMs;
    }

    public void setStaleMs(Long staleMs) {
        this.staleMs = staleMs;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof PipelineHealthEvent that)) {
            return false;
        }
        return eventTime == that.eventTime
                && Objects.equals(symbol, that.symbol)
                && Objects.equals(eventType, that.eventType)
                && Objects.equals(source, that.source)
                && Objects.equals(gapFromId, that.gapFromId)
                && Objects.equals(gapToId, that.gapToId)
                && Objects.equals(lateCount, that.lateCount)
                && Objects.equals(reconnectCount, that.reconnectCount)
                && Objects.equals(staleMs, that.staleMs);
    }

    @Override
    public int hashCode() {
        return Objects.hash(
                symbol,
                eventType,
                source,
                eventTime,
                gapFromId,
                gapToId,
                lateCount,
                reconnectCount,
                staleMs);
    }

    @Override
    public String toString() {
        return "PipelineHealthEvent{"
                + "symbol='" + symbol + '\''
                + ", eventType='" + eventType + '\''
                + ", source='" + source + '\''
                + ", eventTime=" + eventTime
                + ", gapFromId=" + gapFromId
                + ", gapToId=" + gapToId
                + ", lateCount=" + lateCount
                + ", reconnectCount=" + reconnectCount
                + ", staleMs=" + staleMs
                + '}';
    }
}
