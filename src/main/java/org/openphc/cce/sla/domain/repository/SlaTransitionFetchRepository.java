package org.openphc.cce.sla.domain.repository;

import org.openphc.cce.common.entity.StepSlaStateTransition;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.time.OffsetDateTime;
import java.util.UUID;

/**
 * The evaluator's fetch path over {@code step_sla_state_transition}.
 *
 * <p>Deliberately separate from cce-common-util's {@code StepSlaStateTransitionRepository}, which is the
 * shared read side (a step's thresholds, needed by both services). Fetching rows for processing is this
 * service's alone, so the query that does it — and the pessimistic lock it takes — lives here rather than
 * somewhere the Matcher Service could reach for it.
 *
 * <p>{@code next_attempt_at} passing is what makes a row eligible; {@code process_by} is joined in as a
 * redundant, index-friendly bound, and {@code step_instance} is fetched with each row and locked with it
 * (see {@link SlaTransitionFetchRepositoryCustomImpl#fetchTransitions}).
 */
@Repository
public interface SlaTransitionFetchRepository extends JpaRepository<StepSlaStateTransition, UUID>,
        SlaTransitionFetchRepositoryCustom {

    /**
     * The {@code cce.sla.transitions.due} gauge: rows the next cycle will fetch.
     *
     * <p>Carries {@link #fetchTransitions}'s row-eligibility predicate — the gauge has to count what the
     * next cycle will fetch, or it stops being a backlog. Counting every unprocessed row would instead
     * fold in the whole future schedule, so it would track enrolment volume rather than lateness and
     * could never sit near zero. Deliberately no join to {@code StepInstance} and no lock here: this is a
     * plain count, not a claim, so it never contends with a replica mid-batch.
     */
    @Query("""
            SELECT COUNT(t) FROM StepSlaStateTransition t
            WHERE t.processed = false
              AND t.nextAttemptAt <= :now
            """)
    long countDueTransitions(@Param("now") OffsetDateTime now);
}
