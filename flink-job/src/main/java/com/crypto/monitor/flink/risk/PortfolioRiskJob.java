package com.crypto.monitor.flink.risk;

import com.crypto.monitor.common.config.KafkaTopics;
import com.crypto.monitor.common.model.AggTradeEvent;
import com.crypto.monitor.common.risk.AccountRiskLimits;
import com.crypto.monitor.common.risk.MarkPriceTick;
import com.crypto.monitor.common.risk.PortfolioRiskEvent;
import com.crypto.monitor.common.risk.PortfolioRiskSnapshot;
import com.crypto.monitor.common.risk.RiskAuditEvent;
import com.crypto.monitor.common.risk.RiskCommandEvent;
import com.crypto.monitor.common.risk.SimulatedFillEvent;
import com.crypto.monitor.flink.pipeline.CryptoAnomalyPipeline;
import com.crypto.monitor.flink.serialization.AggTradeDeserializationSchema;
import java.io.File;
import java.time.Duration;
import java.util.Map;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.typeutils.PojoTypeInfo;
import org.apache.flink.api.java.typeutils.TypeExtractor;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Stage 6 Loop 2 Flink streaming job for Simulated Portfolio Risk:
 * joins {@code simulated-fills} + {@code risk-commands} with throttled {@code agg-trades} mark prices
 * and writes MtM PnL, margin, drawdown, and latched kill switches to InfluxDB, Redis, MySQL, and Kafka.
 */
public final class PortfolioRiskJob {

    private static final Logger LOG = LoggerFactory.getLogger(PortfolioRiskJob.class);

    private PortfolioRiskJob() {
    }

    public static void main(String[] args) throws Exception {
        String kafkaBootstrap = argOrEnv(args, "--kafka-bootstrap", "KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        String tradesTopic = argOrEnv(args, "--trades-topic", "KAFKA_TRADES_TOPIC", KafkaTopics.AGG_TRADES);
        String fillsTopic = argOrEnv(args, "--fills-topic", "KAFKA_SIM_FILLS_TOPIC", KafkaTopics.SIMULATED_FILLS);
        String commandsTopic = argOrEnv(args, "--commands-topic", "KAFKA_RISK_COMMANDS_TOPIC", KafkaTopics.RISK_COMMANDS);
        String auditTopic = argOrEnv(args, "--audit-topic", "KAFKA_RISK_AUDIT_TOPIC", KafkaTopics.RISK_AUDIT);
        String groupId = argOrEnv(args, "--group-id", "PORTFOLIO_RISK_GROUP_ID", "crypto-portfolio-risk");
        String startingOffsets = argOrEnv(args, "--starting-offsets", "KAFKA_STARTING_OFFSETS", "latest");
        int parallelism = Integer.parseInt(argOrEnv(args, "--parallelism", "FLINK_PARALLELISM", "2"));
        long checkpointIntervalMs = Long.parseLong(argOrEnv(args, "--checkpoint-interval-ms", "FLINK_CHECKPOINT_INTERVAL_MS", "10000"));
        String checkpointDir = argOrEnv(
                args,
                "--checkpoint-dir",
                "PORTFOLIO_RISK_CHECKPOINT_DIR",
                new File("checkpoints-risk").getAbsoluteFile().toURI().toString());
        long markThrottleMs = Long.parseLong(argOrEnv(args, "--mark-throttle-ms", "PORTFOLIO_MARK_THROTTLE_MS", "500"));

        boolean influxEnabled = Boolean.parseBoolean(argOrEnv(args, "--influx-enabled", "INFLUXDB_ENABLED", "true"));
        String influxUrl = argOrEnv(args, "--influx-url", "INFLUXDB_URL", "http://localhost:8086");
        String influxOrg = argOrEnv(args, "--influx-org", "INFLUXDB_ORG", "crypto-monitor");
        String portfolioBucket = argOrEnv(args, "--portfolio-bucket", "INFLUXDB_PORTFOLIO_BUCKET", "portfolio_risk");
        String influxToken = argOrEnv(args, "--influx-token", "INFLUXDB_TOKEN", "crypto-monitor-dev-token");

        boolean mysqlEnabled = Boolean.parseBoolean(argOrEnv(args, "--mysql-enabled", "MYSQL_ENABLED", "true"));
        String mysqlUrl = argOrEnv(
                args,
                "--mysql-url",
                "MYSQL_JDBC_URL",
                "jdbc:mysql://localhost:3306/" + envOrDefault("MYSQL_DATABASE", "crypto_monitor")
                        + "?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC");
        String mysqlUser = argOrEnv(args, "--mysql-user", "MYSQL_USER", "monitor");
        String mysqlPassword = argOrEnv(args, "--mysql-password", "MYSQL_PASSWORD", "monitorpassword123");

        boolean redisEnabled = Boolean.parseBoolean(argOrEnv(args, "--redis-enabled", "REDIS_ENABLED", "true"));
        String redisHost = argOrEnv(args, "--redis-host", "REDIS_HOST", "localhost");
        int redisPort = Integer.parseInt(argOrEnv(args, "--redis-port", "REDIS_PORT", "6379"));

        Configuration flinkConfig = new Configuration();
        flinkConfig.set(PipelineOptions.GENERIC_TYPES, false);
        if (checkpointIntervalMs > 0) {
            flinkConfig.set(CheckpointingOptions.CHECKPOINTING_INTERVAL, Duration.ofMillis(checkpointIntervalMs));
            flinkConfig.set(CheckpointingOptions.CHECKPOINTING_CONSISTENCY_MODE, CheckpointingMode.AT_LEAST_ONCE);
            flinkConfig.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, checkpointDir);
            flinkConfig.set(
                    CheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION,
                    ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        }

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(flinkConfig);
        env.setParallelism(parallelism);

        verifyPojoType(AggTradeEvent.class);
        verifyPojoType(SimulatedFillEvent.class);
        verifyPojoType(RiskCommandEvent.class);
        verifyPojoType(MarkPriceTick.class);
        verifyPojoType(AccountPositionEntry.class);
        verifyPojoType(AccountPortfolioState.class);
        verifyPojoType(PortfolioInputEvent.class);
        verifyPojoType(PortfolioRiskSnapshot.class);
        verifyPojoType(PortfolioRiskEvent.class);
        verifyPojoType(RiskAuditEvent.class);

        OffsetsInitializer offsets = switch (startingOffsets) {
            case "earliest" -> OffsetsInitializer.earliest();
            case "latest" -> OffsetsInitializer.latest();
            case "committed-earliest" -> OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST);
            case "committed-latest" -> OffsetsInitializer.committedOffsets(OffsetResetStrategy.LATEST);
            default -> throw new IllegalArgumentException("Unsupported startingOffsets: " + startingOffsets);
        };

        KafkaSource<AggTradeEvent> tradesSource = KafkaSource.<AggTradeEvent>builder()
                .setBootstrapServers(kafkaBootstrap)
                .setTopics(tradesTopic)
                .setGroupId(groupId + "-marks")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setProperty("enable.auto.commit", "false")
                .setValueOnlyDeserializer(new AggTradeDeserializationSchema())
                .build();

        KafkaSource<SimulatedFillEvent> fillsSource = KafkaSource.<SimulatedFillEvent>builder()
                .setBootstrapServers(kafkaBootstrap)
                .setTopics(fillsTopic)
                .setGroupId(groupId + "-fills")
                .setStartingOffsets(offsets)
                .setProperty("enable.auto.commit", "false")
                .setValueOnlyDeserializer(new SimulatedFillDeserializationSchema())
                .build();

        KafkaSource<RiskCommandEvent> commandsSource = KafkaSource.<RiskCommandEvent>builder()
                .setBootstrapServers(kafkaBootstrap)
                .setTopics(commandsTopic)
                .setGroupId(groupId + "-commands")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setProperty("enable.auto.commit", "false")
                .setValueOnlyDeserializer(new RiskCommandDeserializationSchema())
                .build();

        DataStream<AggTradeEvent> marketTrades = env.fromSource(
                tradesSource, WatermarkStrategy.noWatermarks(), "kafka-mark-trades");
        DataStream<SimulatedFillEvent> fills = env.fromSource(
                fillsSource, WatermarkStrategy.noWatermarks(), "kafka-simulated-fills");
        DataStream<RiskCommandEvent> commands = env.fromSource(
                commandsSource, WatermarkStrategy.noWatermarks(), "kafka-risk-commands");

        Map<String, AccountRiskLimits> defaults = Map.of(
                "acct-steady", AccountRiskLimits.defaultFor("acct-steady"),
                "acct-noisy", AccountRiskLimits.defaultFor("acct-noisy"),
                "acct-aggressive", AccountRiskLimits.defaultFor("acct-aggressive"));
        MySqlAccountLimitsLoader limitsLoader = new MySqlAccountLimitsLoader(
                mysqlEnabled, mysqlUrl, mysqlUser, mysqlPassword, defaults);

        LOG.info(
                "Starting PortfolioRiskJob (bootstrap={}, fillsTopic={}, tradesTopic={}, commandsTopic={}, "
                        + "parallelism={}, markThrottleMs={}, influxEnabled={}, mysqlEnabled={}, redisEnabled={})",
                kafkaBootstrap, fillsTopic, tradesTopic, commandsTopic,
                parallelism, markThrottleMs, influxEnabled, mysqlEnabled, redisEnabled);

        PortfolioRiskPipeline.Outputs outputs = PortfolioRiskPipeline.build(
                marketTrades, fills, commands, markThrottleMs, limitsLoader);

        if (influxEnabled) {
            outputs.snapshots()
                    .sinkTo(new InfluxDbPortfolioRiskSink(
                            influxUrl, influxOrg, portfolioBucket, influxToken, 10, 1000L))
                    .name("influxdb-portfolio-risk-sink");
        }
        if (redisEnabled) {
            outputs.snapshots()
                    .sinkTo(new RedisPortfolioRiskSink(redisHost, redisPort))
                    .name("redis-portfolio-risk-sink");
        }
        if (mysqlEnabled) {
            outputs.riskEvents()
                    .sinkTo(new MySqlRiskEventSink(mysqlUrl, mysqlUser, mysqlPassword))
                    .name("mysql-risk-events-sink");

            KafkaSource<RiskAuditEvent> auditSource = KafkaSource.<RiskAuditEvent>builder()
                    .setBootstrapServers(kafkaBootstrap)
                    .setTopics(auditTopic)
                    .setGroupId(groupId + "-audit")
                    .setStartingOffsets(offsets)
                    .setProperty("enable.auto.commit", "false")
                    .setValueOnlyDeserializer(new RiskAuditDeserializationSchema())
                    .build();
            env.fromSource(auditSource, WatermarkStrategy.noWatermarks(), "kafka-risk-audit")
                    .sinkTo(new MySqlRiskAuditSink(mysqlUrl, mysqlUser, mysqlPassword, 50, 500L))
                    .name("mysql-risk-audit-sink");
        }
        outputs.cancelCommands()
                .sinkTo(new KafkaRiskCommandSink(kafkaBootstrap, commandsTopic))
                .name("kafka-risk-command-sink");

        env.execute("simulated-portfolio-risk-job");
    }

    private static <T> void verifyPojoType(Class<T> clazz) {
        TypeInformation<T> typeInfo = TypeExtractor.getForClass(clazz);
        if (!(typeInfo instanceof PojoTypeInfo)) {
            throw new IllegalStateException(clazz.getSimpleName() + " must resolve to PojoTypeInfo, got: " + typeInfo);
        }
    }

    private static String argOrEnv(String[] args, String flag, String envKey, String defaultValue) {
        String eqPrefix = flag + "=";
        for (int i = 0; i < args.length; i++) {
            if (args[i].startsWith(eqPrefix)) {
                return args[i].substring(eqPrefix.length());
            }
            if (flag.equals(args[i]) && i + 1 < args.length) {
                return args[i + 1];
            }
        }
        return envOrDefault(envKey, defaultValue);
    }

    private static String envOrDefault(String key, String defaultValue) {
        String value = System.getenv(key);
        return (value == null || value.isBlank()) ? defaultValue : value.trim();
    }
}
