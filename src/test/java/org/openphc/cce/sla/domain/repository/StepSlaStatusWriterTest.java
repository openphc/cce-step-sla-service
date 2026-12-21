package org.openphc.cce.sla.domain.repository;

import org.junit.jupiter.api.Test;
import org.openphc.cce.common.entity.StepInstance;
import org.openphc.cce.common.enums.SlaStatus;
import org.openphc.cce.common.enums.StepStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.ParameterizedPreparedStatementSetter;

import java.sql.PreparedStatement;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

/** The one write the evaluator makes to step_instance: sla_status and updated_at, never Matcher's columns. */
class StepSlaStatusWriterTest {

    @Test
    void writesSlaStatusAndUpdatedAtAlone_forEveryStep_inOneBatch() throws Exception {
        assertEquals("UPDATE step_instance SET sla_status = ?, updated_at = ? WHERE id = ?",
                StepSlaStatusWriter.UPDATE_SLA_STATUS);

        JdbcTemplate jdbcTemplate = mock(JdbcTemplate.class);
        PreparedStatement statement = mock(PreparedStatement.class);
        StepInstance overdue = StepInstance.builder().id(UUID.randomUUID())
                .stepStatus(StepStatus.NOT_STARTED).slaStatus(SlaStatus.OVERDUE).build();
        StepInstance met = StepInstance.builder().id(UUID.randomUUID())
                .stepStatus(StepStatus.COMPLETED).slaStatus(SlaStatus.MET).build();
        List<StepInstance> steps = List.of(overdue, met);
        doAnswer(call -> {
            ParameterizedPreparedStatementSetter<StepInstance> setter = call.getArgument(3);
            for (StepInstance step : steps) {
                setter.setValues(statement, step);
            }
            return new int[][] {{1, 1}};
        }).when(jdbcTemplate).batchUpdate(eq(StepSlaStatusWriter.UPDATE_SLA_STATUS), eq(steps), eq(2), any());

        new StepSlaStatusWriter(jdbcTemplate).write(steps);

        verify(jdbcTemplate).batchUpdate(eq(StepSlaStatusWriter.UPDATE_SLA_STATUS), eq(steps), anyInt(), any());
        verify(statement).setString(1, "OVERDUE");
        verify(statement).setObject(3, overdue.getId());
        verify(statement).setString(1, "MET");
        verify(statement).setObject(3, met.getId());
        verify(statement, times(2)).setObject(eq(2), any(OffsetDateTime.class));
    }
}
