package com.crypto.monitor.collector.replay;

import com.crypto.monitor.common.config.KafkaTopics;
import com.crypto.monitor.common.model.AggTradeEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Stage 5 accelerated Kafka replay CLI ({@code --mode=replay}).
 * Reads a bounded snapshot from {@code agg-trades}, orders events by {@code (tradeTime, aggTradeId)},
 * and replays them into {@code agg-trades-replay} at {@code 10x}, {@code 50x}, or {@code max} speed.
 */
public final class KafkaReplayTool {

    private static final Logger LOG = LoggerFactory.getLogger(KafkaReplayTool.class);

    public record Options(
            String kafkaBootstrap,
            String sourceTopic,
            String targetTopic,
            double speedMultiplier,
            long maxRecords,
            Set<String> symbolFilter,
            long maxSleepMs) {

        public static Options fromArgs(String[] args) {
            String kafkaBootstrap = "localhost:9092";
            String sourceTopic = KafkaTopics.AGG_TRADES;
            String targetTopic = KafkaTopics.AGG_TRADES_REPLAY;
            String speedRaw = "max";
            long maxRecords = 0L;
            String symbolsRaw = "";
            long maxSleepMs = 2_000L;

            for (int i = 0; i < args.length; i++) {
                String arg = args[i];
                if (arg.startsWith("--kafka-bootstrap=")) {
                    kafkaBootstrap = arg.substring("--kafka-bootstrap=".length());
                } else if ("--kafka-bootstrap".equals(arg) && i + 1 < args.length) {
                    kafkaBootstrap = args[++i];
                } else if (arg.startsWith("--source-topic=")) {
                    sourceTopic = arg.substring("--source-topic=".length());
                } else if ("--source-topic".equals(arg) && i + 1 < args.length) {
                    sourceTopic = args[++i];
                } else if (arg.startsWith("--target-topic=")) {
                    targetTopic = arg.substring("--target-topic=".length());
                } else if ("--target-topic".equals(arg) && i + 1 < args.length) {
                    targetTopic = args[++i];
                } else if (arg.startsWith("--speed=")) {
                    speedRaw = arg.substring("--speed=".length());
                } else if ("--speed".equals(arg) && i + 1 < args.length) {
                    speedRaw = args[++i];
                } else if (arg.startsWith("--max-records=")) {
                    maxRecords = Long.parseLong(arg.substring("--max-records=".length()));
                } else if ("--max-records".equals(arg) && i + 1 < args.length) {
                    maxRecords = Long.parseLong(args[++i]);
                } else if (arg.startsWith("--symbols=")) {
                    symbolsRaw = arg.substring("--symbols=".length());
                } else if ("--symbols".equals(arg) && i + 1 < args.length) {
                    symbolsRaw = args[++i];
                } else if (arg.startsWith("--max-sleep-ms=")) {
                    maxSleepMs = Long.parseLong(arg.substring("--max-sleep-ms=".length()));
                } else if ("--max-sleep-ms".equals(arg) && i + 1 < args.length) {
                    maxSleepMs = Long.parseLong(args[++i]);
                } else {
                    throw new IllegalArgumentException("Unknown or incomplete argument: " + arg);
                }
            }

            double speedMultiplier = parseSpeed(speedRaw);
            Set<String> symbols = symbolsRaw == null || symbolsRaw.isBlank()
                    ? Set.of()
                    : Arrays.stream(symbolsRaw.split(","))
                            .map(String::trim)
                            .filter(s -> !s.isEmpty())
                            .map(s -> s.toUpperCase(Locale.ROOT))
                            .collect(Collectors.toUnmodifiableSet());

            return new Options(
                    kafkaBootstrap,
                    sourceTopic,
                    targetTopic,
                    speedMultiplier,
                    maxRecords,
                    symbols,
                    maxSleepMs);
        }

        private static double parseSpeed(String speedRaw) {
            String normalized = speedRaw.trim().toLowerCase(Locale.ROOT);
            if ("max".equals(normalized) || "inf".equals(normalized)) {
                return Double.POSITIVE_INFINITY;
            }
            if (normalized.endsWith("x")) {
                normalized = normalized.substring(0, normalized.length() - 1);
            }
            double value = Double.parseDouble(normalized);
            if (value <= 0 || Double.isNaN(value)) {
                throw new IllegalArgumentException("--speed must be 'max' or > 0, got: " + speedRaw);
            }
            return value;
        }
    }

    public record ReplayRecord(
            String symbol,
            long tradeTime,
            long aggTradeId,
            String payload) {
    }

    private final ObjectMapper objectMapper = new ObjectMapper();

    public boolean run(String[] args) {
        Options options = Options.fromArgs(args);
        LOG.info(
                "Starting Kafka replay (bootstrap={}, source={}, target={}, speed={}, maxRecords={}, symbols={})",
                options.kafkaBootstrap(),
                options.sourceTopic(),
                options.targetTopic(),
                Double.isInfinite(options.speedMultiplier()) ? "max" : options.speedMultiplier() + "x",
                options.maxRecords(),
                options.symbolFilter().isEmpty() ? "ALL" : options.symbolFilter());

        List<ReplayRecord> slice;
        try {
            slice = readBoundedSlice(options);
        } catch (Exception e) {
            LOG.error("Failed reading source slice from Kafka: {}", e.getMessage(), e);
            return false;
        }

        List<ReplayRecord> ordered = sortAndFilter(slice, options.symbolFilter(), options.maxRecords());
        if (ordered.isEmpty()) {
            LOG.warn("No records available to replay from topic {}", options.sourceTopic());
            return true;
        }

        long firstEventMs = ordered.get(0).tradeTime();
        long lastEventMs = ordered.get(ordered.size() - 1).tradeTime();
        Set<String> uniqueSymbols = new HashSet<>();
        for (ReplayRecord rec : ordered) {
            uniqueSymbols.add(rec.symbol());
        }

        long startWallNs = System.nanoTime();
        Properties prodProps = new Properties();
        prodProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, options.kafkaBootstrap());
        prodProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        prodProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        prodProps.put(ProducerConfig.ACKS_CONFIG, "all");
        prodProps.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
        prodProps.put(ProducerConfig.LINGER_MS_CONFIG, "5");
        prodProps.put(ProducerConfig.BATCH_SIZE_CONFIG, Integer.toString(65_536));

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(prodProps)) {
            long prevTradeTime = firstEventMs;
            for (ReplayRecord rec : ordered) {
                long sleepMs = computeSleepMillis(
                        prevTradeTime,
                        rec.tradeTime(),
                        options.speedMultiplier(),
                        options.maxSleepMs());
                if (sleepMs > 0L) {
                    Thread.sleep(sleepMs);
                }
                prevTradeTime = rec.tradeTime();
                ProducerRecord<String, String> outRecord = new ProducerRecord<>(
                        options.targetTopic(),
                        null,
                        rec.tradeTime(),
                        rec.symbol(),
                        rec.payload());
                producer.send(outRecord);
            }
            producer.flush();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            LOG.warn("Replay interrupted");
            return false;
        } catch (Exception e) {
            LOG.error("Failed publishing replayed records: {}", e.getMessage(), e);
            return false;
        }

        long wallMs = Math.max(1L, (System.nanoTime() - startWallNs) / 1_000_000L);
        double throughput = (ordered.size() * 1000.0) / wallMs;
        LOG.info(
                "Replay complete: replayedRecords={}, uniqueSymbols={}, eventSpanMs={}, wallDurationMs={}, throughputPerSec={}",
                ordered.size(),
                uniqueSymbols.size(),
                Math.max(0L, lastEventMs - firstEventMs),
                wallMs,
                String.format(Locale.ROOT, "%.1f", throughput));
        return true;
    }

    private List<ReplayRecord> readBoundedSlice(Options options) throws Exception {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, options.kafkaBootstrap());
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, "2000");

        List<ReplayRecord> collected = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            List<PartitionInfo> partitionInfos = consumer.partitionsFor(options.sourceTopic(), Duration.ofSeconds(10));
            if (partitionInfos == null || partitionInfos.isEmpty()) {
                return collected;
            }
            List<TopicPartition> partitions = partitionInfos.stream()
                    .map(p -> new TopicPartition(options.sourceTopic(), p.partition()))
                    .toList();

            consumer.assign(partitions);
            consumer.seekToBeginning(partitions);
            Map<TopicPartition, Long> endOffsets = consumer.endOffsets(partitions, Duration.ofSeconds(10));

            Set<TopicPartition> activePartitions = new HashSet<>();
            for (TopicPartition tp : partitions) {
                long endOffset = endOffsets.getOrDefault(tp, 0L);
                if (consumer.position(tp) < endOffset) {
                    activePartitions.add(tp);
                }
            }

            while (!activePartitions.isEmpty()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(250));
                for (ConsumerRecord<String, String> record : records) {
                    TopicPartition tp = new TopicPartition(record.topic(), record.partition());
                    long endOffset = endOffsets.getOrDefault(tp, 0L);
                    if (record.offset() < endOffset && record.value() != null) {
                        AggTradeEvent event = objectMapper.readValue(record.value(), AggTradeEvent.class);
                        collected.add(new ReplayRecord(
                                event.getSymbol(),
                                event.getTradeTime(),
                                event.getAggTradeId(),
                                record.value()));
                    }
                    if (record.offset() + 1 >= endOffset) {
                        activePartitions.remove(tp);
                    }
                }
                for (TopicPartition tp : new ArrayList<>(activePartitions)) {
                    long endOffset = endOffsets.getOrDefault(tp, 0L);
                    if (consumer.position(tp) >= endOffset) {
                        activePartitions.remove(tp);
                    }
                }
            }
        }
        return collected;
    }

    public static List<ReplayRecord> sortAndFilter(
            List<ReplayRecord> records,
            Set<String> symbolFilter,
            long maxRecords) {
        return records.stream()
                .filter(r -> r != null && r.symbol() != null)
                .filter(r -> symbolFilter == null || symbolFilter.isEmpty() || symbolFilter.contains(r.symbol()))
                .sorted(Comparator.comparingLong(ReplayRecord::tradeTime)
                        .thenComparingLong(ReplayRecord::aggTradeId))
                .limit(maxRecords > 0 ? maxRecords : Long.MAX_VALUE)
                .toList();
    }

    public static long computeSleepMillis(
            long prevTradeTime,
            long nextTradeTime,
            double speedMultiplier,
            long maxSleepMs) {
        if (Double.isInfinite(speedMultiplier) || speedMultiplier <= 0.0 || nextTradeTime <= prevTradeTime) {
            return 0L;
        }
        long scaled = Math.round((nextTradeTime - prevTradeTime) / speedMultiplier);
        if (scaled <= 0L) {
            return 0L;
        }
        return maxSleepMs > 0L ? Math.min(scaled, maxSleepMs) : scaled;
    }
}
