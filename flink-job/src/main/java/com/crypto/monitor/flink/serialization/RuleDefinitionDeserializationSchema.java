package com.crypto.monitor.flink.serialization;

import com.crypto.monitor.common.model.RuleDefinition;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;

/**
 * Deserializes JSON {@link RuleDefinition} messages from Kafka {@code rule-changes}.
 */
public class RuleDefinitionDeserializationSchema implements DeserializationSchema<RuleDefinition> {

    private static final long serialVersionUID = 1L;
    private transient ObjectMapper objectMapper;

    @Override
    public void open(InitializationContext context) {
        this.objectMapper = new ObjectMapper();
    }

    @Override
    public RuleDefinition deserialize(byte[] message) throws IOException {
        if (message == null || message.length == 0) {
            return null;
        }
        if (objectMapper == null) {
            objectMapper = new ObjectMapper();
        }
        return objectMapper.readValue(message, RuleDefinition.class);
    }

    @Override
    public boolean isEndOfStream(RuleDefinition nextElement) {
        return false;
    }

    @Override
    public TypeInformation<RuleDefinition> getProducedType() {
        return TypeInformation.of(RuleDefinition.class);
    }
}
