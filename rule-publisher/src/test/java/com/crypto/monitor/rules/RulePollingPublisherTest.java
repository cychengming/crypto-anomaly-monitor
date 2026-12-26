package com.crypto.monitor.rules;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.crypto.monitor.common.model.RuleDefinition;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class RulePollingPublisherTest {

    @Test
    void publishesInitialRulesAndOnlyRepublishesIncrementedVersionsWithRetrySafety() throws Exception {
        RuleDefinition moveV1 = rule("*:FIXED_PRICE_MOVE_1M", "*", RuleDefinition.FIXED_PRICE_MOVE_1M, 1, "0.005");
        RuleDefinition surgeV1 = rule("*:VOLUME_SURGE_1M", "*", RuleDefinition.VOLUME_SURGE_1M, 1, "3.0");
        AtomicReference<List<RuleDefinition>> currentRules = new AtomicReference<>(List.of(moveV1, surgeV1));

        List<RuleDefinition> published = new ArrayList<>();
        AtomicBoolean failNextPublish = new AtomicBoolean(false);

        RuleChangePublisher mockPublisher = rule -> {
            if (failNextPublish.compareAndSet(true, false)) {
                throw new RuntimeException("Transient Kafka error");
            }
            published.add(rule);
        };

        RulePollingPublisher poller = new RulePollingPublisher(currentRules::get, mockPublisher);

        assertThat(poller.pollOnce()).isEqualTo(2);
        assertThat(published).extracting(RuleDefinition::getRuleKey)
                .containsExactly("*:FIXED_PRICE_MOVE_1M", "*:VOLUME_SURGE_1M");

        // Second poll with identical versions must publish nothing
        assertThat(poller.pollOnce()).isZero();
        assertThat(published).hasSize(2);

        // Bump only FIXED_PRICE_MOVE_1M to version 2, simulate transient failure, then retry
        RuleDefinition moveV2 = rule("*:FIXED_PRICE_MOVE_1M", "*", RuleDefinition.FIXED_PRICE_MOVE_1M, 2, "0.002");
        currentRules.set(List.of(moveV2, surgeV1));
        failNextPublish.set(true);

        assertThatThrownBy(poller::pollOnce).hasMessageContaining("Transient Kafka error");
        assertThat(published).hasSize(2);

        // Retry must still publish moveV2 because version tracking did not advance on failure
        assertThat(poller.pollOnce()).isEqualTo(1);
        assertThat(published).hasSize(3);
        assertThat(published.get(2)).isEqualTo(moveV2);
    }

    private static RuleDefinition rule(
            String key, String symbol, String name, int version, String threshold) {
        return new RuleDefinition(
                key,
                symbol,
                name,
                version,
                true,
                new BigDecimal(threshold),
                60_000L,
                1_735_100_000_000L);
    }
}
