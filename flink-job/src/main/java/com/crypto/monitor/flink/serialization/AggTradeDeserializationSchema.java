package com.crypto.monitor.flink.serialization;

import com.crypto.monitor.common.model.AggTradeEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import org.apache.flink.api.common.serialization.AbstractDeserializationSchema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Deserializes JSON-encoded {@link AggTradeEvent} records from Kafka.
 */
public class AggTradeDeserializationSchema extends AbstractDeserializationSchema<AggTradeEvent> {

    private static final long serialVersionUID = 1L;
    private static final Logger LOG = LoggerFactory.getLogger(AggTradeDeserializationSchema.class);

    private transient ObjectMapper objectMapper;

    public AggTradeDeserializationSchema() {
        super(AggTradeEvent.class);
    }

    @Override
    public AggTradeEvent deserialize(byte[] message) throws IOException {
        if (message == null || message.length == 0) {
            return null;
        }
        if (objectMapper == null) {
            objectMapper = new ObjectMapper();
        }
        try {
            return objectMapper.readValue(message, AggTradeEvent.class);
        } catch (Exception e) {
            LOG.warn("Skipping malformed AggTradeEvent JSON: {}", new String(message, StandardCharsets.UTF_8), e);
            return null;
        }
    }
}
