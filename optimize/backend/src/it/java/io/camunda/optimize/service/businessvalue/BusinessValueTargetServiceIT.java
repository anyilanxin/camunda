/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.optimize.service.businessvalue;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import io.camunda.optimize.AbstractBrokerlessZeebeCCSMIT;
import io.camunda.optimize.dto.optimize.query.businessvalue.BusinessValueOverviewDto;
import io.camunda.optimize.dto.optimize.query.businessvalue.BusinessValueOverviewDto.MetricRange;
import io.camunda.optimize.dto.optimize.query.businessvalue.BusinessValueTargetResponseDto;
import io.camunda.optimize.dto.optimize.query.businessvalue.BusinessValueTargetUpsertRequestDto;
import io.camunda.optimize.dto.optimize.query.businessvalue.CycleTimeTargetDto;
import io.camunda.optimize.dto.optimize.query.report.single.configuration.target_value.TargetValueUnit;
import io.camunda.optimize.rest.exceptions.ForbiddenException;
import io.camunda.optimize.service.db.repository.BusinessValueOverviewRepository;
import io.camunda.optimize.service.util.importing.ZeebeConstants;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * End-to-end verification that the target upsert path both persists the target and materializes the
 * four overview rows in a single call — the "Apply now → next /overview reflects it" guarantee from
 * {@code bvd-target-solution-design.md} §5–6 and tech design §3.2 (target-write trigger). The
 * controller layer is a straight delegation and is exercised by its unit test.
 */
class BusinessValueTargetServiceIT extends AbstractBrokerlessZeebeCCSMIT {

  private static final String USER = "sherrin@camunda.com";
  private static final String DEFAULT_TENANT = ZeebeConstants.ZEEBE_DEFAULT_TENANT_ID;

  private BusinessValueTargetService targetService;
  private BusinessValueOverviewRepository overviewRepository;

  @BeforeEach
  void setUp() {
    targetService = embeddedOptimizeExtension.getBean(BusinessValueTargetService.class);
    overviewRepository = embeddedOptimizeExtension.getBean(BusinessValueOverviewRepository.class);
  }

  @Test
  void shouldReturnEmptyResponseWhenNoTargetExists() {
    // given a process key with no target ever set
    final String processKey = "no-target-" + System.nanoTime();

    // when
    final BusinessValueTargetResponseDto response =
        targetService.readTarget(USER, DEFAULT_TENANT, processKey);

    // then — the empty-state contract (all target fields null, path echo populated)
    assertThat(response.tenantId()).isEqualTo(DEFAULT_TENANT);
    assertThat(response.processKey()).isEqualTo(processKey);
    assertThat(response.cycleTimeTarget()).isNull();
    assertThat(response.automationRateTargetPct()).isNull();
    assertThat(response.updatedAt()).isNull();
    assertThat(response.updatedBy()).isNull();
  }

  @Test
  void shouldUpsertAndReflectOnImmediateRead() {
    // given a fresh key to isolate the row from other cases
    final String processKey = "round-trip-" + System.nanoTime();

    // when — PUT converts hours→millis and persists with Refresh.True
    final BusinessValueTargetUpsertRequestDto body =
        new BusinessValueTargetUpsertRequestDto(
            new CycleTimeTargetDto(8L, TargetValueUnit.HOURS, null), 85);
    final BusinessValueTargetResponseDto putResponse =
        targetService.upsertTarget(USER, DEFAULT_TENANT, processKey, body);

    // then — response carries the computed millis and the persisted state
    assertThat(putResponse.cycleTimeTarget())
        .isEqualTo(new CycleTimeTargetDto(8L, TargetValueUnit.HOURS, 28_800_000L));
    assertThat(putResponse.automationRateTargetPct()).isEqualTo(85);
    assertThat(putResponse.updatedBy()).isEqualTo(USER);

    // and — a subsequent read returns the same values without any wait
    final BusinessValueTargetResponseDto getResponse =
        targetService.readTarget(USER, DEFAULT_TENANT, processKey);
    assertThat(getResponse.cycleTimeTarget().millis()).isEqualTo(28_800_000L);
    assertThat(getResponse.automationRateTargetPct()).isEqualTo(85);
    assertThat(getResponse.updatedAt()).isNotNull();
    assertThat(getResponse.updatedBy()).isEqualTo(USER);
  }

  @Test
  void shouldMaterializeFourOverviewRowsBeforePutResponseReturns() {
    // given a fresh key so the assertion is not confounded by rows from prior cases
    final String processKey = "recompute-" + System.nanoTime();

    // when
    targetService.upsertTarget(
        USER,
        DEFAULT_TENANT,
        processKey,
        new BusinessValueTargetUpsertRequestDto(
            new CycleTimeTargetDto(2L, TargetValueUnit.DAYS, null), 90));

    // then — the target-write compute path ran synchronously with Refresh.True on each row upsert,
    // so all four range presets must be searchable before the PUT response returned
    for (final MetricRange range : MetricRange.values()) {
      final Optional<BusinessValueOverviewDto> row =
          overviewRepository.getByKey(DEFAULT_TENANT, processKey, range);
      assertThat(row)
          .withFailMessage("Expected overview row for range %s to exist", range.getId())
          .isPresent();
      assertThat(row.get().getCycleTime().getTarget()).isEqualTo(172_800_000L);
      assertThat(row.get().getAutomationRate().getTarget()).isEqualTo(90);
      assertThat(row.get().isHasAnyTarget()).isTrue();
      assertThat(row.get().getTargetsSet()).isEqualTo(2);
    }
  }

  @Test
  void shouldClearBothTargetsWhenNullBodyIsSent() {
    // given a target has been set
    final String processKey = "clear-" + System.nanoTime();
    targetService.upsertTarget(
        USER,
        DEFAULT_TENANT,
        processKey,
        new BusinessValueTargetUpsertRequestDto(
            new CycleTimeTargetDto(8L, TargetValueUnit.HOURS, null), 85));

    // when the user "unsets" both KPIs
    targetService.upsertTarget(
        USER, DEFAULT_TENANT, processKey, new BusinessValueTargetUpsertRequestDto(null, null));

    // then — read returns nulls and every overview row has hasAnyTarget=false
    final BusinessValueTargetResponseDto response =
        targetService.readTarget(USER, DEFAULT_TENANT, processKey);
    assertThat(response.cycleTimeTarget()).isNull();
    assertThat(response.automationRateTargetPct()).isNull();

    for (final MetricRange range : MetricRange.values()) {
      final Optional<BusinessValueOverviewDto> row =
          overviewRepository.getByKey(DEFAULT_TENANT, processKey, range);
      assertThat(row).isPresent();
      assertThat(row.get().isHasAnyTarget()).isFalse();
      assertThat(row.get().getTargetsSet()).isZero();
    }
  }

  @Test
  void shouldForbidReadForUnknownTenant() {
    // given a tenant the default IT user is not authorized to see
    final String forbiddenTenant = "unauthorized-" + System.nanoTime();

    // when + then
    assertThatThrownBy(() -> targetService.readTarget(USER, forbiddenTenant, "any-process"))
        .isInstanceOf(ForbiddenException.class);
  }

  @Test
  void shouldForbidUpsertForUnknownTenant() {
    final String forbiddenTenant = "unauthorized-" + System.nanoTime();

    assertThatThrownBy(
            () ->
                targetService.upsertTarget(
                    USER,
                    forbiddenTenant,
                    "any-process",
                    new BusinessValueTargetUpsertRequestDto(null, 50)))
        .isInstanceOf(ForbiddenException.class);
  }
}
