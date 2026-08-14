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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import io.camunda.optimize.dto.optimize.query.businessvalue.BusinessValueOverviewDto.MetricRange;
import io.camunda.optimize.dto.optimize.query.businessvalue.BusinessValueTargetDto;
import io.camunda.optimize.dto.optimize.query.businessvalue.BusinessValueTargetResponseDto;
import io.camunda.optimize.dto.optimize.query.businessvalue.BusinessValueTargetUpsertRequestDto;
import io.camunda.optimize.dto.optimize.query.businessvalue.CycleTimeTargetDto;
import io.camunda.optimize.dto.optimize.query.definition.DefinitionWithTenantIdsDto;
import io.camunda.optimize.dto.optimize.query.report.single.configuration.target_value.TargetValueUnit;
import io.camunda.optimize.rest.exceptions.BadRequestException;
import io.camunda.optimize.rest.exceptions.ForbiddenException;
import io.camunda.optimize.rest.exceptions.NotFoundException;
import io.camunda.optimize.service.DefinitionService;
import io.camunda.optimize.service.db.repository.BusinessValueTargetRepository;
import io.camunda.optimize.service.db.writer.BusinessValueTargetWriter;
import io.camunda.optimize.service.tenant.TenantService;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class BusinessValueTargetServiceTest {

  private static final String USER = "user-1";
  private static final String TENANT = "tenant-a";
  private static final String PROCESS_KEY = "invoice-automation";

  private BusinessValueTargetWriter writer;
  private BusinessValueTargetRepository repository;
  private BusinessValueOverviewComputeService computeService;
  private TenantService tenantService;
  private DefinitionService definitionService;
  private BusinessValueTargetService service;

  @BeforeEach
  void setUp() {
    writer = mock(BusinessValueTargetWriter.class);
    repository = mock(BusinessValueTargetRepository.class);
    computeService = mock(BusinessValueOverviewComputeService.class);
    tenantService = mock(TenantService.class);
    definitionService = mock(DefinitionService.class);
    when(tenantService.isAuthorizedToSeeTenant(anyString(), anyString())).thenReturn(true);
    stubDefinitionExists(PROCESS_KEY, TENANT);
    service =
        new BusinessValueTargetService(
            writer, repository, computeService, tenantService, definitionService);
  }

  private void stubDefinitionExists(final String processDefinitionKey, final String... tenantIds) {
    final DefinitionWithTenantIdsDto def = mock(DefinitionWithTenantIdsDto.class);
    when(def.getTenantIds()).thenReturn(List.of(tenantIds));
    when(definitionService.getProcessDefinitionWithTenants(processDefinitionKey))
        .thenReturn(Optional.of(def));
  }

  @Test
  void shouldReturnEmptyResponseWhenNoTargetExists() {
    when(repository.getByKey(TENANT, PROCESS_KEY)).thenReturn(Optional.empty());

    final BusinessValueTargetResponseDto response = service.readTarget(USER, TENANT, PROCESS_KEY);

    assertThat(response.tenantId()).isEqualTo(TENANT);
    assertThat(response.processKey()).isEqualTo(PROCESS_KEY);
    assertThat(response.cycleTimeTarget()).isNull();
    assertThat(response.automationRateTargetPct()).isNull();
    assertThat(response.updatedAt()).isNull();
    assertThat(response.updatedBy()).isNull();
  }

  @Test
  void shouldMapPersistedTargetIntoResponseWithComputedMillis() {
    final OffsetDateTime updated = OffsetDateTime.parse("2026-08-01T00:00:00Z");
    when(repository.getByKey(TENANT, PROCESS_KEY))
        .thenReturn(
            Optional.of(
                new BusinessValueTargetDto(
                    PROCESS_KEY, TENANT, 28_800_000L, TargetValueUnit.HOURS, 85, updated, "u")));

    final BusinessValueTargetResponseDto response = service.readTarget(USER, TENANT, PROCESS_KEY);

    assertThat(response.cycleTimeTarget())
        .isEqualTo(new CycleTimeTargetDto(8L, TargetValueUnit.HOURS, 28_800_000L));
    assertThat(response.automationRateTargetPct()).isEqualTo(85);
    assertThat(response.updatedAt()).isEqualTo(updated);
    assertThat(response.updatedBy()).isEqualTo("u");
  }

  @Test
  void shouldPersistUpsertAndTriggerRecomputeForAllFourRanges() {
    final BusinessValueTargetUpsertRequestDto request =
        new BusinessValueTargetUpsertRequestDto(
            new CycleTimeTargetDto(2L, TargetValueUnit.DAYS, null), 90);

    final BusinessValueTargetResponseDto response =
        service.upsertTarget(USER, TENANT, PROCESS_KEY, request);

    final ArgumentCaptor<BusinessValueTargetDto> writeCaptor =
        ArgumentCaptor.forClass(BusinessValueTargetDto.class);
    verify(writer).upsertTarget(writeCaptor.capture());
    final BusinessValueTargetDto written = writeCaptor.getValue();
    assertThat(written.getTenantId()).isEqualTo(TENANT);
    assertThat(written.getProcessDefinitionKey()).isEqualTo(PROCESS_KEY);
    assertThat(written.getCycleTimeTargetMillis()).isEqualTo(172_800_000L);
    assertThat(written.getCycleTimeTargetUnit()).isEqualTo(TargetValueUnit.DAYS);
    assertThat(written.getAutomationRateTargetPct()).isEqualTo(90);
    assertThat(written.getUpdatedBy()).isEqualTo(USER);
    assertThat(written.getUpdatedAt()).isNotNull();

    verify(computeService)
        .computeOverviewRows(
            eq(BusinessValueOverviewScope.definition(TENANT, PROCESS_KEY)),
            eq(List.of(MetricRange.values())),
            eq(BusinessValueOverviewRefreshMode.TARGET_WRITE));

    assertThat(response.cycleTimeTarget().millis()).isEqualTo(172_800_000L);
    assertThat(response.automationRateTargetPct()).isEqualTo(90);
  }

  @Test
  void shouldTreatAllNullNestedCycleTimeAsClear() {
    // Copilot regression guard: {value:null, unit:null} previously slipped past the both-or-neither
    // check and NPE'd in toMillis. Must be treated as an equivalent clear operation.
    final BusinessValueTargetUpsertRequestDto request =
        new BusinessValueTargetUpsertRequestDto(new CycleTimeTargetDto(null, null, null), 85);

    service.upsertTarget(USER, TENANT, PROCESS_KEY, request);

    final ArgumentCaptor<BusinessValueTargetDto> writeCaptor =
        ArgumentCaptor.forClass(BusinessValueTargetDto.class);
    verify(writer).upsertTarget(writeCaptor.capture());
    assertThat(writeCaptor.getValue().getCycleTimeTargetMillis()).isNull();
    assertThat(writeCaptor.getValue().getCycleTimeTargetUnit()).isNull();
    assertThat(writeCaptor.getValue().getAutomationRateTargetPct()).isEqualTo(85);
  }

  @Test
  void shouldAllowClearingBothTargetsWithNullBody() {
    final BusinessValueTargetUpsertRequestDto clear =
        new BusinessValueTargetUpsertRequestDto(null, null);

    service.upsertTarget(USER, TENANT, PROCESS_KEY, clear);

    final ArgumentCaptor<BusinessValueTargetDto> writeCaptor =
        ArgumentCaptor.forClass(BusinessValueTargetDto.class);
    verify(writer).upsertTarget(writeCaptor.capture());
    assertThat(writeCaptor.getValue().getCycleTimeTargetMillis()).isNull();
    assertThat(writeCaptor.getValue().getCycleTimeTargetUnit()).isNull();
    assertThat(writeCaptor.getValue().getAutomationRateTargetPct()).isNull();
  }

  @Test
  void shouldRejectMixedValueAndUnitOnCycleTime() {
    final BusinessValueTargetUpsertRequestDto missingUnit =
        new BusinessValueTargetUpsertRequestDto(new CycleTimeTargetDto(8L, null, null), null);

    assertThatThrownBy(() -> service.upsertTarget(USER, TENANT, PROCESS_KEY, missingUnit))
        .isInstanceOf(BadRequestException.class);
    verifyNoInteractions(writer, computeService);
  }

  @Test
  void shouldRejectUnsupportedCycleTimeUnit() {
    // WEEKS is a valid TargetValueUnit but outside the supported subset.
    final BusinessValueTargetUpsertRequestDto weeks =
        new BusinessValueTargetUpsertRequestDto(
            new CycleTimeTargetDto(1L, TargetValueUnit.WEEKS, null), null);

    assertThatThrownBy(() -> service.upsertTarget(USER, TENANT, PROCESS_KEY, weeks))
        .isInstanceOf(BadRequestException.class);
    verifyNoInteractions(writer, computeService);
  }

  @Test
  void shouldRejectOverflowingCycleTimeConversion() {
    final BusinessValueTargetUpsertRequestDto huge =
        new BusinessValueTargetUpsertRequestDto(
            new CycleTimeTargetDto(Long.MAX_VALUE, TargetValueUnit.DAYS, null), null);

    assertThatThrownBy(() -> service.upsertTarget(USER, TENANT, PROCESS_KEY, huge))
        .isInstanceOf(BadRequestException.class)
        .hasMessageContaining("overflow");
    verifyNoInteractions(writer, computeService);
  }

  @Test
  void shouldReturnNotFoundWhenDefinitionMissing() {
    when(definitionService.getProcessDefinitionWithTenants("ghost")).thenReturn(Optional.empty());

    assertThatThrownBy(
            () ->
                service.upsertTarget(
                    USER, TENANT, "ghost", new BusinessValueTargetUpsertRequestDto(null, 50)))
        .isInstanceOf(NotFoundException.class);
    verifyNoInteractions(writer, computeService);
  }

  @Test
  void shouldReturnNotFoundWhenDefinitionExistsButNotForCallerTenant() {
    stubDefinitionExists(PROCESS_KEY, "other-tenant");

    assertThatThrownBy(
            () ->
                service.upsertTarget(
                    USER, TENANT, PROCESS_KEY, new BusinessValueTargetUpsertRequestDto(null, 50)))
        .isInstanceOf(NotFoundException.class);
    verifyNoInteractions(writer, computeService);
  }

  @Test
  void shouldForbidReadWhenTenantNotAuthorized() {
    when(tenantService.isAuthorizedToSeeTenant(USER, TENANT)).thenReturn(false);

    assertThatThrownBy(() -> service.readTarget(USER, TENANT, PROCESS_KEY))
        .isInstanceOf(ForbiddenException.class);
    verify(repository, never()).getByKey(anyString(), anyString());
  }

  @Test
  void shouldForbidUpsertWhenTenantNotAuthorized() {
    when(tenantService.isAuthorizedToSeeTenant(USER, TENANT)).thenReturn(false);

    assertThatThrownBy(
            () ->
                service.upsertTarget(
                    USER, TENANT, PROCESS_KEY, new BusinessValueTargetUpsertRequestDto(null, 50)))
        .isInstanceOf(ForbiddenException.class);
    verifyNoInteractions(writer, computeService);
    verify(definitionService, never()).getProcessDefinitionWithTenants(any());
  }
}
