package com.guardian.order_service.integration;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;

class IntegrationSetupTest extends AbstractIntegrationTest {

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Test
    void shouldApplyFlywayMigrationsOnRealPostgres() {
        Integer pendingEvents = jdbcTemplate.queryForObject(
                "select count(*) from outbox_events", Integer.class);

        assertThat(pendingEvents).isZero();
    }
}
