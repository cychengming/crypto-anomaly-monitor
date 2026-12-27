package com.crypto.monitor.common.risk;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import org.junit.jupiter.api.Test;

class RiskModelsTest {

    private final ObjectMapper objectMapper = new ObjectMapper();

    @Test
    void controlStateRankAndMonotonicMaxWorkAsExpected() {
        assertThat(RiskControlState.rank(RiskControlState.ACTIVE)).isZero();
        assertThat(RiskControlState.rank(RiskControlState.REDUCE_ONLY)).isEqualTo(1);
        assertThat(RiskControlState.rank(RiskControlState.HALTED)).isEqualTo(2);
        assertThat(RiskControlState.max(RiskControlState.HALTED, RiskControlState.REDUCE_ONLY))
                .isEqualTo(RiskControlState.HALTED);
        assertThat(RiskControlState.max(RiskControlState.ACTIVE, RiskControlState.REDUCE_ONLY))
                .isEqualTo(RiskControlState.REDUCE_ONLY);
    }

    @Test
    void riskPojosRoundTripThroughJackson() throws Exception {
        SimulatedFillEvent fill = new SimulatedFillEvent(
                "exec-1",
                "ord-1",
                "acct-steady",
                "BTCUSDT",
                "BUY",
                new BigDecimal("0.50"),
                new BigDecimal("50000.00"),
                BigDecimal.ZERO,
                1_735_100_000_000L);
        assertThat(objectMapper.readValue(objectMapper.writeValueAsString(fill), SimulatedFillEvent.class))
                .isEqualTo(fill);

        PortfolioRiskSnapshot snapshot = new PortfolioRiskSnapshot(
                "acct-steady",
                1_735_100_010_000L,
                new BigDecimal("75000.00"),
                new BigDecimal("100500.00"),
                new BigDecimal("100500.00"),
                new BigDecimal("500.00"),
                BigDecimal.ZERO,
                new BigDecimal("25000.00"),
                new BigDecimal("25000.00"),
                new BigDecimal("2500.00"),
                new BigDecimal("0.02487562"),
                BigDecimal.ZERO,
                RiskControlState.ACTIVE,
                "BTCUSDT:0.50");
        assertThat(objectMapper.readValue(objectMapper.writeValueAsString(snapshot), PortfolioRiskSnapshot.class))
                .isEqualTo(snapshot);

        RiskAuditEvent audit = new RiskAuditEvent(
                "aud-1",
                "ORDER",
                "acct-steady",
                "ord-1",
                "BTCUSDT",
                "BUY",
                new BigDecimal("0.50"),
                new BigDecimal("50000.00"),
                "APPROVED",
                "OK",
                "gateway",
                1_735_100_010_000L);
        assertThat(objectMapper.readValue(objectMapper.writeValueAsString(audit), RiskAuditEvent.class))
                .isEqualTo(audit);
    }
}
