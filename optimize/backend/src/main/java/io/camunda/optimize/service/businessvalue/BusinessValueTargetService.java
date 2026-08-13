/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.optimize.service.businessvalue;

import io.camunda.optimize.dto.optimize.query.businessvalue.BusinessValueOverviewDto.MetricRange;
import io.camunda.optimize.dto.optimize.query.businessvalue.BusinessValueTargetDto;
import io.camunda.optimize.dto.optimize.query.businessvalue.BusinessValueTargetResponseDto;
import io.camunda.optimize.dto.optimize.query.businessvalue.BusinessValueTargetUpsertRequestDto;
import io.camunda.optimize.dto.optimize.query.businessvalue.CycleTimeTargetDto;
import io.camunda.optimize.dto.optimize.query.report.single.configuration.target_value.TargetValueUnit;
import io.camunda.optimize.rest.exceptions.BadRequestException;
import io.camunda.optimize.rest.exceptions.ForbiddenException;
import io.camunda.optimize.service.db.repository.BusinessValueTargetRepository;
import io.camunda.optimize.service.db.writer.BusinessValueTargetWriter;
import io.camunda.optimize.service.tenant.TenantService;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.springframework.stereotype.Component;

/**
 * Application-layer entry point for the two BVD target REST endpoints. Delegates persistence to
 * {@link BusinessValueTargetWriter} / {@link BusinessValueTargetRepository} and coherence to {@link
 * BusinessValueOverviewComputeService} — the latter guarantees the caller's next {@code /overview}
 * reflects the upsert on any of the four range presets (see {@code bvd-target-technical-design.md}
 * §3.2 target-write trigger and §5.6).
 */
@Component
public class BusinessValueTargetService {

  private static final Map<TargetValueUnit, Duration> UNIT_DURATIONS =
      new EnumMap<>(
          Map.of(
              TargetValueUnit.MILLIS, Duration.ofMillis(1L),
              TargetValueUnit.SECONDS, Duration.ofSeconds(1L),
              TargetValueUnit.MINUTES, Duration.ofMinutes(1L),
              TargetValueUnit.HOURS, Duration.ofHours(1L),
              TargetValueUnit.DAYS, Duration.ofDays(1L)));

  private final BusinessValueTargetWriter writer;
  private final BusinessValueTargetRepository repository;
  private final BusinessValueOverviewComputeService computeService;
  private final TenantService tenantService;

  public BusinessValueTargetService(
      final BusinessValueTargetWriter writer,
      final BusinessValueTargetRepository repository,
      final BusinessValueOverviewComputeService computeService,
      final TenantService tenantService) {
    this.writer = writer;
    this.repository = repository;
    this.computeService = computeService;
    this.tenantService = tenantService;
  }

  public BusinessValueTargetResponseDto readTarget(
      final String userId, final String tenantId, final String processDefinitionKey) {
    ensureTenantAccess(userId, tenantId);
    final Optional<BusinessValueTargetDto> row =
        repository.getByKey(tenantId, processDefinitionKey);
    return row.map(BusinessValueTargetService::toResponseDto)
        .orElseGet(() -> emptyResponse(tenantId, processDefinitionKey));
  }

  public BusinessValueTargetResponseDto upsertTarget(
      final String userId,
      final String tenantId,
      final String processDefinitionKey,
      final BusinessValueTargetUpsertRequestDto request) {
    ensureTenantAccess(userId, tenantId);

    final BusinessValueTargetDto toWrite =
        toPersistenceDto(tenantId, processDefinitionKey, request, userId);
    writer.upsertTarget(toWrite);

    computeService.computeOverviewRows(
        BusinessValueOverviewScope.definition(tenantId, processDefinitionKey),
        List.of(MetricRange.values()),
        BusinessValueOverviewRefreshMode.TARGET_WRITE);

    return toResponseDto(toWrite);
  }

  private void ensureTenantAccess(final String userId, final String tenantId) {
    if (!tenantService.isAuthorizedToSeeTenant(userId, tenantId)) {
      throw new ForbiddenException(
          "user is not authorized to access business-value targets for the requested tenant");
    }
  }

  private BusinessValueTargetDto toPersistenceDto(
      final String tenantId,
      final String processDefinitionKey,
      final BusinessValueTargetUpsertRequestDto request,
      final String userId) {
    final CycleTimeTargetDto cycleTimeInput = request.cycleTimeTarget();
    final Long cycleTimeMillis;
    final TargetValueUnit cycleTimeUnit;
    if (cycleTimeInput == null) {
      cycleTimeMillis = null;
      cycleTimeUnit = null;
    } else {
      validateCycleTimeInput(cycleTimeInput);
      cycleTimeMillis = toMillis(cycleTimeInput.value(), cycleTimeInput.unit());
      cycleTimeUnit = cycleTimeInput.unit();
    }
    validateAutomationRateInput(request.automationRateTargetPct());
    return new BusinessValueTargetDto(
        processDefinitionKey,
        tenantId,
        cycleTimeMillis,
        cycleTimeUnit,
        request.automationRateTargetPct(),
        OffsetDateTime.now(ZoneOffset.UTC),
        userId);
  }

  private static void validateCycleTimeInput(final CycleTimeTargetDto input) {
    final boolean valueSet = input.value() != null;
    final boolean unitSet = input.unit() != null;
    if (valueSet != unitSet) {
      throw new BadRequestException(
          "cycleTimeTarget.value and cycleTimeTarget.unit must both be set or both be null");
    }
    if (valueSet && input.value() < 0) {
      throw new BadRequestException(
          "cycleTimeTarget.value must be non-negative but was " + input.value());
    }
    if (unitSet && !UNIT_DURATIONS.containsKey(input.unit())) {
      throw new BadRequestException(
          "cycleTimeTarget.unit ["
              + input.unit()
              + "] is not supported; allowed: "
              + UNIT_DURATIONS.keySet());
    }
  }

  private static long toMillis(final Long value, final TargetValueUnit unit) {
    return UNIT_DURATIONS.get(unit).multipliedBy(value).toMillis();
  }

  private static void validateAutomationRateInput(final Integer pct) {
    if (pct != null && (pct < 0 || pct > 100)) {
      throw new BadRequestException(
          "automationRateTargetPct must be within [0, 100] but was " + pct);
    }
  }

  private static BusinessValueTargetResponseDto toResponseDto(final BusinessValueTargetDto row) {
    final CycleTimeTargetDto cycleTime =
        row.getCycleTimeTargetMillis() == null
            ? null
            : new CycleTimeTargetDto(
                fromMillis(row.getCycleTimeTargetMillis(), row.getCycleTimeTargetUnit()),
                row.getCycleTimeTargetUnit(),
                row.getCycleTimeTargetMillis());
    return new BusinessValueTargetResponseDto(
        row.getTenantId(),
        row.getProcessDefinitionKey(),
        cycleTime,
        row.getAutomationRateTargetPct(),
        row.getUpdatedAt(),
        row.getUpdatedBy());
  }

  private static long fromMillis(final long millis, final TargetValueUnit unit) {
    return millis / UNIT_DURATIONS.get(unit).toMillis();
  }

  private static BusinessValueTargetResponseDto emptyResponse(
      final String tenantId, final String processDefinitionKey) {
    return new BusinessValueTargetResponseDto(
        tenantId, processDefinitionKey, null, null, null, null);
  }
}
