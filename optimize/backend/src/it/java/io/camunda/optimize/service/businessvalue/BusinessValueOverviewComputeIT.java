/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.optimize.service.businessvalue;

import static org.assertj.core.api.Assertions.assertThat;

import io.camunda.optimize.AbstractBrokerlessZeebeCCSMIT;
import io.camunda.optimize.dto.optimize.query.businessvalue.BusinessValueOverviewDto;
import io.camunda.optimize.dto.optimize.query.businessvalue.BusinessValueOverviewDto.MetricRange;
import io.camunda.optimize.dto.optimize.query.businessvalue.BusinessValueTargetDto;
import io.camunda.optimize.dto.optimize.query.report.single.configuration.target_value.TargetValueUnit;
import io.camunda.optimize.service.dashboard.BusinessValueDashboardService;
import io.camunda.optimize.service.db.repository.BusinessValueOverviewRepository;
import io.camunda.optimize.service.db.writer.BusinessValueTargetWriter;
import io.camunda.optimize.service.util.importing.ZeebeConstants;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Verifies the target-write compute path end to end: writing a target for a single {@code
 * (tenantId, processDefinitionKey)} pair and invoking the compute service produces one overview row
 * per range preset, with the target populated on both KPI blocks and {@code met=null} because no
 * completed instances have been imported. The scheduler sweep and post-instance verdict encoding
 * are exercised by the FE-level integration paths that consume {@code /overview}.
 */
class BusinessValueOverviewComputeIT extends AbstractBrokerlessZeebeCCSMIT {

  private static final String PROCESS_KEY = "invoice-automation";
  private static final String PROCESS_NAME_FALLBACK = PROCESS_KEY;
  private static final String DEFAULT_TENANT = ZeebeConstants.ZEEBE_DEFAULT_TENANT_ID;
  private static final Long CYCLE_TARGET_MILLIS = 28_800_000L;
  private static final Integer AUTOMATION_TARGET_PCT = 85;

  private BusinessValueTargetWriter targetWriter;
  private BusinessValueOverviewComputeService computeService;
  private BusinessValueOverviewRepository overviewRepository;

  @BeforeEach
  void setUp() {
    targetWriter = embeddedOptimizeExtension.getBean(BusinessValueTargetWriter.class);
    computeService = embeddedOptimizeExtension.getBean(BusinessValueOverviewComputeService.class);
    overviewRepository = embeddedOptimizeExtension.getBean(BusinessValueOverviewRepository.class);
    // AbstractBrokerlessZeebeCCSMIT.cleanupOptimizeData() wipes Optimize data between tests, so
    // the ApplicationReadyEvent-driven seed is only visible to the first test. Reseed here so the
    // compute service can look up the two per-process seeded reports on every run.
    embeddedOptimizeExtension.getBean(BusinessValueDashboardService.class).reconcile();
  }

  @Test
  void shouldMaterializeOneRowPerRangeForTargetWriteScope() {
    // given a target written for one (tenant, process) pair
    targetWriter.upsertTarget(
        new BusinessValueTargetDto(
            PROCESS_KEY,
            DEFAULT_TENANT,
            CYCLE_TARGET_MILLIS,
            TargetValueUnit.HOURS,
            AUTOMATION_TARGET_PCT,
            OffsetDateTime.parse("2026-08-05T04:00:15Z"),
            "sherrin@camunda.com"));

    // when compute runs with a Definition scope across all 4 range presets under TARGET_WRITE
    // refresh (WAIT_UNTIL) so the rows are searchable on the next call
    computeService.computeOverviewRows(
        BusinessValueOverviewScope.definition(DEFAULT_TENANT, PROCESS_KEY),
        List.of(
            MetricRange.SEVEN_DAYS,
            MetricRange.THIRTY_DAYS,
            MetricRange.THREE_MONTHS,
            MetricRange.SIX_MONTHS),
        BusinessValueOverviewRefreshMode.TARGET_WRITE);

    // then one row exists per range with the target propagated; value/met stay null because no
    // instances have been imported yet
    for (final MetricRange range : MetricRange.values()) {
      final Optional<BusinessValueOverviewDto> row =
          overviewRepository.getByKey(DEFAULT_TENANT, PROCESS_KEY, range);
      assertThat(row)
          .as("row for range %s", range)
          .isPresent()
          .hasValueSatisfying(
              r -> {
                assertThat(r.getTenantId()).isEqualTo(DEFAULT_TENANT);
                assertThat(r.getProcessDefinitionKey()).isEqualTo(PROCESS_KEY);
                assertThat(r.getProcessDefinitionName()).isEqualTo(PROCESS_NAME_FALLBACK);
                assertThat(r.getMetricRange()).isEqualTo(range);
                assertThat(r.getCycleTime().getTarget()).isEqualTo(CYCLE_TARGET_MILLIS);
                assertThat(r.getCycleTime().getValue()).isNull();
                assertThat(r.getCycleTime().getMet()).isNull();
                assertThat(r.getAutomationRate().getTarget()).isEqualTo(AUTOMATION_TARGET_PCT);
                assertThat(r.getAutomationRate().getValue()).isNull();
                assertThat(r.getAutomationRate().getMet()).isNull();
                assertThat(r.isHasAnyTarget()).isTrue();
                assertThat(r.getTargetsSet()).isEqualTo(2);
                assertThat(r.getTargetsMet()).isZero();
              });
    }
  }

  @Test
  void shouldSkipWriteWhenAllScopeAndNoDefinitionsExist() {
    // given no imported process definitions and no targets

    // when a scheduler sweep runs across all 4 ranges
    computeService.computeOverviewRows(
        BusinessValueOverviewScope.all(),
        List.of(
            MetricRange.SEVEN_DAYS,
            MetricRange.THIRTY_DAYS,
            MetricRange.THREE_MONTHS,
            MetricRange.SIX_MONTHS),
        BusinessValueOverviewRefreshMode.SCHEDULER);

    // then no rows are written for our process key
    for (final MetricRange range : MetricRange.values()) {
      assertThat(overviewRepository.getByKey(DEFAULT_TENANT, PROCESS_KEY, range)).isEmpty();
    }
  }
}
