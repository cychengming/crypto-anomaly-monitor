package com.crypto.monitor.flink.risk;

import static org.assertj.core.api.Assertions.assertThat;

import com.crypto.monitor.common.model.AggTradeEvent;
import com.crypto.monitor.common.risk.AccountRiskLimits;
import com.crypto.monitor.common.risk.PortfolioRiskEvent;
import com.crypto.monitor.common.risk.PortfolioRiskSnapshot;
import com.crypto.monitor.common.risk.RiskCommandEvent;
import com.crypto.monitor.common.risk.RiskControlState;
import com.crypto.monitor.common.risk.SimulatedFillEvent;
import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;
import org.apache.flink.api.connector.sink2.WriterInitContext;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

class Stage6PortfolioRiskMiniClusterTest {

    @RegisterExtension
    static final MiniClusterExtension MINI_CLUSTER = new MiniClusterExtension(
            new MiniClusterResourceConfiguration.Builder()
                    .setNumberTaskManagers(1)
                    .setNumberSlotsPerTaskManager(4)
                    .build());

    private static final ConcurrentHashMap<String, List<Object>> COLLECTED = new ConcurrentHashMap<>();

    @Test
    void endToEndPortfolioRiskPipelineExecutesWithoutGenericTypes() throws Exception {
        String runId = UUID.randomUUID().toString();
        COLLECTED.put(runId + ":snaps", new CopyOnWriteArrayList<>());
        COLLECTED.put(runId + ":events", new CopyOnWriteArrayList<>());
        COLLECTED.put(runId + ":cmds", new CopyOnWriteArrayList<>());

        try {
            Configuration config = new Configuration();
            config.set(PipelineOptions.GENERIC_TYPES, false);

            StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment(config);
            env.setParallelism(2);

            DataStream<AggTradeEvent> trades = env.fromData(List.of(
                    new AggTradeEvent("BTCUSDT", 1L, new BigDecimal("50000"), new BigDecimal("0.1"), 1000L, false, false, 1010L),
                    new AggTradeEvent("BTCUSDT", 2L, new BigDecimal("51000"), new BigDecimal("0.1"), 2000L, false, false, 2010L)));

            DataStream<SimulatedFillEvent> fills = env.fromData(List.of(
                    new SimulatedFillEvent("exec-1", "ord-1", "acct-steady", "BTCUSDT", "BUY",
                            new BigDecimal("0.5"), new BigDecimal("50000"), BigDecimal.ZERO, 1500L),
                    new SimulatedFillEvent("exec-2", "ord-2", "acct-steady", "BTCUSDT", "SELL",
                            new BigDecimal("0.5"), new BigDecimal("50500"), BigDecimal.ZERO, 2500L)));

            DataStream<RiskCommandEvent> commands = env.fromData(List.of(
                    new RiskCommandEvent("cmd-ignore", "acct-steady", RiskCommandEvent.CMD_CANCEL_ALL,
                            RiskControlState.HALTED, "ignored", "test", 3000L)));

            AccountLimitsLoader limits = new StaticAccountLimitsLoader(
                    Map.of("acct-steady", AccountRiskLimits.defaultFor("acct-steady")));

            PortfolioRiskPipeline.Outputs outputs = PortfolioRiskPipeline.build(
                    trades, fills, commands, 0L, limits);

            outputs.snapshots().sinkTo(new CollectingSink<>(runId + ":snaps"));
            outputs.riskEvents().sinkTo(new CollectingSink<>(runId + ":events"));
            outputs.cancelCommands().sinkTo(new CollectingSink<>(runId + ":cmds"));

            env.execute("stage6-portfolio-risk-minicluster-test");

            List<PortfolioRiskSnapshot> snaps = COLLECTED.get(runId + ":snaps").stream()
                    .map(PortfolioRiskSnapshot.class::cast)
                    .toList();

            assertThat(snaps).isNotEmpty();
            assertThat(snaps).anyMatch(s -> "acct-steady".equals(s.getAccountId())
                    && s.getRealizedPnl().compareTo(new BigDecimal("250")) == 0);
        } finally {
            COLLECTED.remove(runId + ":snaps");
            COLLECTED.remove(runId + ":events");
            COLLECTED.remove(runId + ":cmds");
        }
    }

    private static final class CollectingSink<T> implements Sink<T> {

        private static final long serialVersionUID = 1L;
        private final String key;

        private CollectingSink(String key) {
            this.key = key;
        }

        @Override
        public SinkWriter<T> createWriter(WriterInitContext context) {
            return new SinkWriter<>() {
                @Override
                public void write(T element, Context ctx) {
                    COLLECTED.get(key).add(element);
                }

                @Override
                public void flush(boolean endOfInput) {
                }

                @Override
                public void close() {
                }
            };
        }
    }
}
