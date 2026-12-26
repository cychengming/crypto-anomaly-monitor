package com.crypto.monitor.flink.risk;

import com.crypto.monitor.common.risk.RiskCommandEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;

/**
 * Deserializes JSON {@link RiskCommandEvent} records from Kafka {@code risk-commands}.
 */
public class RiskCommandDeserializationSchema implements DeserializationSchema<RiskCommandEvent> {

    private static final long serialVersionUID = 1L;
    private transient ObjectMapper objectMapper;

    @Override
    public void open(InitializationContext context) {
        this.objectMapper = new ObjectMapper();
    }

    @Override
    public RiskCommandEvent deserialize(byte[] message) throws IOException {
        if (message == null || message.length == 0) {
            return null;
        }
        if (objectMapper == null) {
            objectMapper = new ObjectMapper();
        }
        return objectMapper.readValue(message, RiskCommandEvent.class);
    }

    @Override
    public boolean isEndOfStream(RiskCommandEvent nextElement) {
        return false;
    }

    @Override
    public TypeInformation<RiskCommandEvent> getProducedType() {
        return TypeInformation.of(RiskCommandEvent.class);
    }
}
