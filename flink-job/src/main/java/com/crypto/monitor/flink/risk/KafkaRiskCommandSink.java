package com.crypto.monitor.flink.risk;

import com.crypto.monitor.common.risk.RiskCommandEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.util.Properties;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

/**
 * Publishes automated kill-switch commands (e.g. {@code CANCEL_ALL}) from Flink {@code PortfolioRiskJob}
 * back to Kafka {@code risk-commands}.
 */
public class KafkaRiskCommandSink implements Sink<RiskCommandEvent> {

    private static final long serialVersionUID = 1L;

    private final String bootstrapServers;
    private final String topic;

    public KafkaRiskCommandSink(String bootstrapServers, String topic) {
        this.bootstrapServers = bootstrapServers;
        this.topic = topic;
    }

    @Override
    public SinkWriter<RiskCommandEvent> createWriter(WriterInitContext context) {
        return new Writer(bootstrapServers, topic);
    }

    private static final class Writer implements SinkWriter<RiskCommandEvent> {

        private final String topic;
        private final ObjectMapper objectMapper = new ObjectMapper();
        private final KafkaProducer<String, String> producer;

        private Writer(String bootstrapServers, String topic) {
            this.topic = topic;
            Properties props = new Properties();
            props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
            props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
            props.put(ProducerConfig.ACKS_CONFIG, "all");
            props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
            this.producer = new KafkaProducer<>(props);
        }

        @Override
        public void write(RiskCommandEvent command, Context context) throws IOException {
            if (command == null || command.getAccountId() == null) {
                return;
            }
            try {
                String json = objectMapper.writeValueAsString(command);
                producer.send(new ProducerRecord<>(topic, command.getAccountId(), json)).get();
            } catch (Exception e) {
                throw new IOException("Failed sending RiskCommandEvent to Kafka", e);
            }
        }

        @Override
        public void flush(boolean endOfInput) {
            producer.flush();
        }

        @Override
        public void close() {
            producer.flush();
            producer.close();
        }
    }
}
