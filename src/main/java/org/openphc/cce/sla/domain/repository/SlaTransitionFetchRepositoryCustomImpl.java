package org.openphc.cce.sla.domain.repository;

import jakarta.persistence.EntityManager;
import jakarta.persistence.LockModeType;
import org.hibernate.Locking;
import org.hibernate.Session;
import org.openphc.cce.common.entity.StepSlaStateTransition;
import org.springframework.data.domain.Limit;

import java.time.OffsetDateTime;
import java.util.List;

/**
 * The fetch behind {@link SlaTransitionFetchRepositoryCustom}.
 */
class SlaTransitionFetchRepositoryCustomImpl implements SlaTransitionFetchRepositoryCustom {

    static final String FETCH_DUE = """
            SELECT t FROM StepSlaStateTransition t
            JOIN FETCH t.stepInstance s
            WHERE t.processed = false
              AND t.nextAttemptAt <= :now
              AND t.processBy <= :now
            ORDER BY t.processBy ASC
            """;

    /** {@code jakarta.persistence.lock.timeout} of -2: Hibernate's {@code SKIP LOCKED}. */
    private static final int SKIP_LOCKED = -2;

    private final EntityManager entityManager;

    SlaTransitionFetchRepositoryCustomImpl(EntityManager entityManager) {
        this.entityManager = entityManager;
    }

    /**
     * Fetch a batch of transitions that have come round: a deadline that has passed, or a step recorded
     * on time whose {@code MET} is waiting to be written.
     *
     * <p>{@code FOR UPDATE SKIP LOCKED} is what makes this safe to run on every instance at once: each
     * caller takes rows no one else holds and steps over the rest instead of blocking. The row lock
     * <em>is</em> what reserves the row, so no lease table and no leader election are needed.
     *
     * <h2>The step is locked with its row</h2>
     * A step has up to three transition rows (its two thresholds and its {@code MET_CONDITION_REACHED}),
     * and locking the transition row alone only protects one row at a time: two replicas could each
     * claim a different row of the <em>same</em> step and judge it at once, and the verdict committed last
     * would stand even where the forward-only rule forbids it. And Matcher could complete the step while
     * the batch judged it from the copy it had read. So the lock covers the step too, and a row is skipped
     * if either it or its step is held. On PostgreSQL this emits {@code ... join step_instance si1_0 ...
     * for no key update of ssst1_0,si1_0 skip locked}. A step is then held by exactly one replica, and
     * kept from Matcher, for as long as that replica's batch transaction runs; see
     * {@link org.openphc.cce.sla.service.SlaTransitionApplier}'s {@code MAX_BATCH_SIZE}, which bounds it.
     *
     * <p>Hibernate 6 locked every table the query fetched. Hibernate 7, which came with the upgrade to
     * Spring Boot 4, locks only the root entity's table unless told otherwise: with {@code @Lock} on a
     * {@code @Query}, this fetch emitted {@code for no key update of ssst1_0} and the step went unlocked.
     * JPA 3.2's {@code PessimisticLockScope} has no setting for fetched joins, and neither the
     * {@code jakarta.persistence.lock.scope} hint nor {@code EXTENDED} changes the SQL. Only
     * {@link Locking.Scope#INCLUDE_FETCHES} does. Hibernate deprecates it for removal in 8.0, where JPA 4's
     * {@code PessimisticLockScope} takes its place; when it goes, this stops compiling rather than
     * silently losing the lock. {@code StepLockPostgresTest} checks the lock itself.
     *
     * <p>The fetch also hands the applier every step it judges, so a batch costs one query however large
     * it grows, and a step's rows in the same batch all see the one managed instance: a verdict the first
     * writes is visible to the rest. The join must keep {@code FETCH} (or otherwise select from
     * {@code s}): a bare {@code JOIN t.stepInstance s} is pruned from the SQL, since the association is
     * non-null and nothing of {@code s} is used, and the step's lock goes with it.
     *
     * <p>Selects on {@code next_attempt_at}, equal to {@code process_by} initially and pushed out by a
     * failure so a retry is deferred without rewriting {@code process_by} — which stays the immutable
     * record of when the deadline fell. The {@code process_by <= :now} bound is redundant with
     * {@code next_attempt_at <= :now} ({@code next_attempt_at} is never earlier than {@code process_by}),
     * but paired with the partial index {@code idx_sslt_due_order} (on {@code process_by}, Matcher's
     * migration) it lets Postgres walk that index in {@code ORDER BY} order and stop after one batch,
     * instead of reading and sorting the whole due backlog — the join makes that sort more expensive, not
     * less, so the two changes ship together.
     *
     * <p>One query for all three transition types. {@code MET_CONDITION_REACHED} needs no predicate of
     * its own: Matcher writes it with a {@code process_by} of the {@code completed_at} that satisfied it,
     * so it is already past and this fetch takes it on the next cycle — which is what retired the
     * separate sweep of {@code step_instance} that used to settle {@code MET}.
     *
     * <p>The only way a transition row is fetched. There is deliberately no second path reaching rows by
     * their step's state — taking a settled step's remaining row ahead of its deadline would buy nothing
     * and cost the retry contract. Nothing would change: the verdict is a function of {@code process_by}
     * and the step's own columns, none of which move while the row is pending, so an early apply produces
     * exactly the outcome the deadline produces later. And such a query would have to ask for
     * {@code next_attempt_at > :now}, which is precisely the state {@code backOff} puts a failed row
     * into — it would re-fetch on the next cycle a row the back-off had just deferred, so the exponential
     * interval would never take effect for the rows it covered.
     */
    @Override
    @SuppressWarnings("removal") // Locking.Scope: see above
    public List<StepSlaStateTransition> fetchTransitions(OffsetDateTime now, Limit limit) {
        return entityManager.unwrap(Session.class)
                .createSelectionQuery(FETCH_DUE, StepSlaStateTransition.class)
                .setParameter("now", now)
                .setMaxResults(limit.max())
                .setLockMode(LockModeType.PESSIMISTIC_WRITE)
                .setLockScope(Locking.Scope.INCLUDE_FETCHES)
                .setHint("jakarta.persistence.lock.timeout", SKIP_LOCKED)
                .getResultList();
    }
}
