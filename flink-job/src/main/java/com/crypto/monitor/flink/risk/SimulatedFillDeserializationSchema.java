package com.crypto.monitor.flink.risk;

import com.crypto.monitor.common.risk.SimulatedFillEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;

/**
 * Deserializes JSON {@link SimulatedFillEvent} records from Kafka {@code simulated-fills}.
 */
public class SimulatedFillDeserializationSchema implements DeserializationSchema<SimulatedFillEvent> {

    private static final long serialVersionUID = 1L;
    private transient ObjectMapper objectMapper;

    @Override
    public void open(InitializationContext context) {
        this.objectMapper = new ObjectMapper();
    }

    @Override
    public SimulatedFillEvent deserialize(byte[] message) throws IOException {
        if (message == null || message.length == 0) {
            return null;
        }
        if (objectMapper == null) {
            objectMapper = new ObjectMapper();
        }
        return objectMapper.readValue(message, SimulatedFillEvent.class);
    }

    @Override
    public boolean isEndOfStream(SimulatedFillEvent nextElement) {
        return false;
    }

    @Override
    public TypeInformation<SimulatedFillEvent> getProducedType() {
        return TypeInformation.of(SimulatedFillEvent.class);
    }
}
