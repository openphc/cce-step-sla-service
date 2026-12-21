package org.openphc.cce.sla.domain.repository;

import org.openphc.cce.common.entity.StepSlaStateTransition;
import org.springframework.data.domain.Limit;

import java.time.OffsetDateTime;
import java.util.List;

/**
 * The fetch, as a Spring Data fragment of {@link SlaTransitionFetchRepository}. It is written by hand,
 * not as a {@code @Query}, because its lock must cover the joined {@code step_instance} as well as the
 * transition row, and Hibernate takes that only through its own API — see
 * {@link SlaTransitionFetchRepositoryCustomImpl}.
 */
public interface SlaTransitionFetchRepositoryCustom {

    /**
     * Fetch, and lock, a batch of transitions that have come round, each with its step.
     *
     * @see SlaTransitionFetchRepositoryCustomImpl#fetchTransitions
     */
    List<StepSlaStateTransition> fetchTransitions(OffsetDateTime now, Limit limit);
}
