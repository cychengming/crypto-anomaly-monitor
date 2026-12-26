package com.crypto.monitor.rules;

import static org.assertj.core.api.Assertions.assertThat;

import com.crypto.monitor.common.model.RuleDefinition;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import org.testcontainers.utility.MountableFile;

@Testcontainers(disabledWithoutDocker = true)
class MySqlRuleRepositoryContractTest {

    @Container
    static final MySQLContainer<?> MYSQL = new MySQLContainer<>(DockerImageName.parse("mysql:8.4.13"))
            .withDatabaseName("crypto_monitor")
            .withUsername("monitor")
            .withPassword("monitorpassword123")
            .withCopyFileToContainer(
                    MountableFile.forHostPath("../infra/mysql/init/01-schema.sql"),
                    "/docker-entrypoint-initdb.d/01-schema.sql");

    @Test
    void loadsSeededRulesAndDetectsVersionedUpdates() throws Exception {
        MySqlRuleRepository repository = new MySqlRuleRepository(
                MYSQL.getJdbcUrl(),
                MYSQL.getUsername(),
                MYSQL.getPassword());

        List<RuleDefinition> published = new ArrayList<>();
        RulePollingPublisher poller = new RulePollingPublisher(repository, published::add);

        int initialCount = poller.pollOnce();
        assertThat(initialCount).isEqualTo(4);
        assertThat(published)
                .extracting(RuleDefinition::getRuleKey)
                .containsExactlyInAnyOrder(
                        "*:FIXED_PRICE_MOVE_1M",
                        "*:VOLUME_SURGE_1M",
                        "*:RETURN_ZSCORE_1M",
                        "*:VWAP_DEVIATION_1M");

        try (Connection conn = DriverManager.getConnection(
                MYSQL.getJdbcUrl(), MYSQL.getUsername(), MYSQL.getPassword());
             Statement stmt = conn.createStatement()) {
            stmt.executeUpdate(
                    "UPDATE rules SET threshold_value = 0.0025000000, rule_version = rule_version + 1 "
                            + "WHERE rule_key = '*:FIXED_PRICE_MOVE_1M'");
        }

        int updatedCount = poller.pollOnce();
        assertThat(updatedCount).isEqualTo(1);
        assertThat(published).hasSize(5);
        RuleDefinition updated = published.get(4);
        assertThat(updated.getRuleKey()).isEqualTo("*:FIXED_PRICE_MOVE_1M");
        assertThat(updated.getRuleVersion()).isEqualTo(2);
        assertThat(updated.getThresholdValue()).isEqualByComparingTo("0.0025");
    }
}
