package org.openphc.cce.sla.domain.repository;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.openphc.cce.sla.service.SlaTransitionApplier;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The fetch's locks, against PostgreSQL.
 *
 * <p>The fetch must lock each row's step as well as the row ({@link SlaTransitionFetchRepositoryCustomImpl}).
 * Hibernate 7, which came with Spring Boot 4, stopped doing so for a {@code @Query} with {@code @Lock}, and
 * no unit test noticed, since the lock exists only in the SQL. So these tests hold a batch's transaction
 * open and act on its step from another connection: Matcher completing it, and a second replica fetching
 * its other row.
 *
 * <p>The schema is generated from the entities: what is under test is the locking, not the owning
 * services' migrations. The batch size is 1, so a batch takes one row of a step and leaves the other.
 */
@SpringBootTest(properties = "cce.sla.batch-size=1")
@ActiveProfiles("contexttest")
@Testcontainers
class StepLockPostgresTest {

    @Container
    @ServiceConnection
    static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer("postgres:16-alpine");

    private static final OffsetDateTime NOW = OffsetDateTime.now(ZoneOffset.UTC);

    @Autowired
    private SlaTransitionApplier applier;

    @Autowired
    private PlatformTransactionManager transactionManager;

    @Autowired
    private DataSource dataSource;

    @Autowired
    private JdbcTemplate jdbc;

    private final ExecutorService otherConnection = Executors.newSingleThreadExecutor();

    @BeforeEach
    void emptyTables() {
        jdbc.execute("TRUNCATE step_sla_state_transition, step_instance_history, deviation, step_instance CASCADE");
    }

    @AfterEach
    void stopOtherConnection() {
        otherConnection.shutdownNow();
    }

    @Test
    void matcherWaitsForABatchHoldingTheStep_evenOneThatWritesNothingToIt() throws Exception {
        // Already OVERDUE, so its retried due-date row records nothing: the batch writes nothing to the
        // step, and only the fetch's own lock can hold Matcher off.
        UUID step = seedStep("OVERDUE");
        seedRow(step, "DUE_DATE_REACHED", NOW.minusDays(3));
        TransactionTemplate batch = new TransactionTemplate(transactionManager);
        Future<?>[] completion = new Future<?>[1];

        batch.executeWithoutResult(status -> {
            assertEquals(1, applier.fetchAndApply(new ArrayList<>(), new ArrayList<>()));
            completion[0] = otherConnection.submit(() -> completeStep(step));
            // Held by the batch: Matcher cannot complete the step while it is being judged.
            assertThrows(TimeoutException.class, () -> completion[0].get(1, TimeUnit.SECONDS));
        });
        completion[0].get(10, TimeUnit.SECONDS);

        Map<String, Object> row = jdbc.queryForMap(
                "SELECT step_status, sla_status, matched_event_id FROM step_instance WHERE id = ?", step);
        assertEquals("COMPLETED", row.get("step_status"));
        assertEquals("OVERDUE", row.get("sla_status"));
        assertFalse(row.get("matched_event_id") == null, "the completion's matched event is kept");
    }

    @Test
    void aSecondReplicaSkipsARowWhoseStepIsHeld_soTheForwardOnlyRuleHoldsAcrossReplicas() throws Exception {
        UUID step = seedStep(null);
        seedRow(step, "DUE_DATE_REACHED", NOW.minusDays(3));
        seedRow(step, "MISSED_DATE_REACHED", NOW.minusDays(2));
        TransactionTemplate batch = new TransactionTemplate(transactionManager);

        batch.executeWithoutResult(status -> {
            // This replica takes the due-date row, and with it the step.
            assertEquals(1, applier.fetchAndApply(new ArrayList<>(), new ArrayList<>()));
            // Another replica, on its own transaction, steps over the missed-date row rather than
            // judging the same step at once — and rather than waiting.
            Future<Integer> secondReplica = otherConnection.submit(
                    () -> applier.fetchAndApply(new ArrayList<>(), new ArrayList<>()));
            assertEquals(0, get(secondReplica));
        });
        // Once the first batch commits, the missed-date row is free, and finds the step OVERDUE.
        assertEquals(1, applier.fetchAndApply(new ArrayList<>(), new ArrayList<>()));

        assertEquals("MISSED", jdbc.queryForObject(
                "SELECT sla_status FROM step_instance WHERE id = ?", String.class, step));
        assertEquals(2, jdbc.queryForObject(
                "SELECT count(*) FROM deviation WHERE step_instance_id = ?", Integer.class, step));
        // History follows the order the verdicts were reached in.
        assertEquals(List.of("OVERDUE", "MISSED"), jdbc.queryForList(
                "SELECT sla_status FROM step_instance_history WHERE step_instance_id = ? ORDER BY changed_at",
                String.class, step));
    }

    private static <T> T get(Future<T> future) {
        try {
            return future.get(10, TimeUnit.SECONDS);
        } catch (Exception e) {
            throw new AssertionError("the second replica did not return: it waited on the first", e);
        }
    }

    /** A mandatory step, due three days ago. Foreign keys are off for this insert: no protocol is needed. */
    private UUID seedStep(String slaStatus) throws SQLException {
        UUID id = UUID.randomUUID();
        try (Connection connection = dataSource.getConnection()) {
            connection.createStatement().execute("SET session_replication_role = replica");
            try (PreparedStatement insert = connection.prepareStatement("""
                    INSERT INTO step_instance (id, protocol_instance_id, action_id, repeat_index, step_status,
                      sla_status, due_date, required_behavior, created_at, updated_at)
                    VALUES (?, ?, 'action', 0, 'NOT_STARTED', ?, ?, 'must', ?, ?)""")) {
                insert.setObject(1, id);
                insert.setObject(2, UUID.randomUUID());
                insert.setString(3, slaStatus);
                insert.setObject(4, NOW.minusDays(3));
                insert.setObject(5, NOW.minusDays(10));
                insert.setObject(6, NOW.minusDays(10));
                insert.executeUpdate();
            } finally {
                connection.createStatement().execute("SET session_replication_role = origin");
            }
        }
        return id;
    }

    private void seedRow(UUID step, String type, OffsetDateTime processBy) {
        jdbc.update("""
                INSERT INTO step_sla_state_transition (id, step_instance_id, transition_type, process_by,
                  is_processed, attempts, next_attempt_at, created_at)
                VALUES (?, ?, ?, ?, false, 0, ?, ?)""",
                UUID.randomUUID(), step, type, processBy, processBy, NOW.minusDays(10));
    }

    /** What Matcher writes when a late event completes the step. */
    private Void completeStep(UUID step) throws SQLException {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement update = connection.prepareStatement("""
                     UPDATE step_instance SET step_status = 'COMPLETED', completed_at = ?, matched_event_id = ?,
                       updated_at = ? WHERE id = ?""")) {
            update.setObject(1, NOW.minusDays(1));
            update.setObject(2, UUID.randomUUID());
            update.setObject(3, OffsetDateTime.now(ZoneOffset.UTC));
            update.setObject(4, step);
            update.executeUpdate();
        }
        return null;
    }
}
