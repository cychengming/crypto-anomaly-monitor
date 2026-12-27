package com.crypto.monitor.risk;

/**
 * Unchecked exception thrown when a critical Kafka risk event ({@code simulated-fills} or
 * {@code risk-commands}) fails synchronous broker acknowledgement.
 */
public final class RiskEventPublishException extends RuntimeException {

    private static final long serialVersionUID = 1L;

    private final String topic;
    private final String key;

    public RiskEventPublishException(String topic, String key, String message, Throwable cause) {
        super(message, cause);
        this.topic = topic;
        this.key = key;
    }

    public String getTopic() {
        return topic;
    }

    public String getKey() {
        return key;
    }
}
