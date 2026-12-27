package com.crypto.monitor.flink.risk;

import com.crypto.monitor.common.risk.RiskAuditEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;

/**
 * Deserializes {@link RiskAuditEvent} JSON records from Kafka {@code risk-audit}.
 */
public final class RiskAuditDeserializationSchema implements DeserializationSchema<RiskAuditEvent> {

    private static final long serialVersionUID = 1L;
    private transient ObjectMapper objectMapper;

    @Override
    public void open(InitializationContext context) {
        this.objectMapper = new ObjectMapper();
    }

    @Override
    public RiskAuditEvent deserialize(byte[] message) throws IOException {
        if (message == null || message.length == 0) {
            return null;
        }
        return mapper().readValue(message, RiskAuditEvent.class);
    }

    @Override
    public boolean isEndOfStream(RiskAuditEvent nextElement) {
        return false;
    }

    @Override
    public TypeInformation<RiskAuditEvent> getProducedType() {
        return TypeInformation.of(RiskAuditEvent.class);
    }

    private ObjectMapper mapper() {
        if (objectMapper == null) {
            objectMapper = new ObjectMapper();
        }
        return objectMapper;
    }
}
