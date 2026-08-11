/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.optimize.service.businessvalue;

import io.camunda.optimize.dto.optimize.DefinitionType;
import io.camunda.optimize.dto.optimize.query.businessvalue.BusinessValueOverviewDto;
import io.camunda.optimize.dto.optimize.query.businessvalue.BusinessValueOverviewDto.AutomationRateBlock;
import io.camunda.optimize.dto.optimize.query.businessvalue.BusinessValueOverviewDto.CycleTimeBlock;
import io.camunda.optimize.dto.optimize.query.businessvalue.BusinessValueOverviewDto.MetricRange;
import io.camunda.optimize.dto.optimize.query.businessvalue.BusinessValueTargetDto;
import io.camunda.optimize.dto.optimize.query.definition.DefinitionWithTenantIdsDto;
import io.camunda.optimize.dto.optimize.query.report.AdditionalProcessReportEvaluationFilterDto;
import io.camunda.optimize.dto.optimize.query.report.SingleReportEvaluationResult;
import io.camunda.optimize.dto.optimize.query.report.single.ReportDataDefinitionDto;
import io.camunda.optimize.dto.optimize.query.report.single.filter.data.date.DateUnit;
import io.camunda.optimize.dto.optimize.query.report.single.process.filter.ProcessFilterDto;
import io.camunda.optimize.dto.optimize.query.report.single.process.filter.util.ProcessFilterBuilder;
import io.camunda.optimize.dto.optimize.query.report.single.result.hyper.MapResultEntryDto;
import io.camunda.optimize.service.DefinitionService;
import io.camunda.optimize.service.dashboard.BusinessValueDashboardService;
import io.camunda.optimize.service.db.report.PlainReportEvaluationHandler;
import io.camunda.optimize.service.db.report.ReportEvaluationInfo;
import io.camunda.optimize.service.db.report.result.MapCommandResult;
import io.camunda.optimize.service.db.repository.BusinessValueTargetRepository;
import io.camunda.optimize.service.db.writer.BusinessValueOverviewWriter;
import java.time.OffsetDateTime;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.slf4j.Logger;
import org.springframework.stereotype.Component;

/**
 * Materializes {@code business-value-overview} rows for a given scope and set of range presets.
 * Every write path — scheduler sweeps, target-write recompute, stale-read backstop — funnels
 * through {@link #computeOverviewRows} so the write side stays single-source-of-truth.
 *
 * <p>Only the two target-bearing seeded reports are evaluated ({@code bv-duration-by-process} and
 * {@code bv-automation-rate-by-process}). Volume has no target in v1 and is not part of the L0
 * rollup — L0's non-target volume tiles read live values through Optimize's evaluate API.
 */
@Component
public class BusinessValueOverviewComputeService {

  private static final Logger LOG =
      org.slf4j.LoggerFactory.getLogger(BusinessValueOverviewComputeService.class);

  private final BusinessValueTargetRepository targetRepository;
  private final BusinessValueOverviewWriter overviewWriter;
  private final DefinitionService definitionService;
  private final PlainReportEvaluationHandler reportEvaluationHandler;

  public BusinessValueOverviewComputeService(
      final BusinessValueTargetRepository targetRepository,
      final BusinessValueOverviewWriter overviewWriter,
      final DefinitionService definitionService,
      final PlainReportEvaluationHandler reportEvaluationHandler) {
    this.targetRepository = targetRepository;
    this.overviewWriter = overviewWriter;
    this.definitionService = definitionService;
    this.reportEvaluationHandler = reportEvaluationHandler;
  }

  public void computeOverviewRows(
      final BusinessValueOverviewScope scope,
      final List<MetricRange> ranges,
      final BusinessValueOverviewRefreshMode refreshMode) {
    if (scope == null) {
      throw new IllegalArgumentException("scope must not be null");
    }
    if (ranges == null || ranges.isEmpty()) {
      throw new IllegalArgumentException("ranges must not be null or empty");
    }
    if (refreshMode == null) {
      throw new IllegalArgumentException("refreshMode must not be null");
    }

    final List<DefinitionEntry> definitions = resolveDefinitions(scope);
    if (definitions.isEmpty()) {
      LOG.debug("No process definitions in scope for business-value overview compute; skipping");
      return;
    }

    final Map<String, BusinessValueTargetDto> targetsByDocId = readTargets(scope);
    final OffsetDateTime now = OffsetDateTime.now(ZoneOffset.UTC);

    final List<BusinessValueOverviewDto> rowsToUpsert = new ArrayList<>();
    for (final MetricRange range : ranges) {
      for (final DefinitionEntry def : definitions) {
        rowsToUpsert.add(buildRow(def, range, targetsByDocId, now));
      }
    }

    dispatchWrite(rowsToUpsert, refreshMode);
  }

  private BusinessValueOverviewDto buildRow(
      final DefinitionEntry def,
      final MetricRange range,
      final Map<String, BusinessValueTargetDto> targetsByDocId,
      final OffsetDateTime now) {
    final Double cycleMillis =
        evaluatePerProcess(
            BusinessValueDashboardService.DURATION_BY_PROCESS_REPORT_ID,
            range,
            def.tenantId(),
            def.processDefinitionKey());
    final Double automationPct =
        evaluatePerProcess(
            BusinessValueDashboardService.AUTOMATION_RATE_BY_PROCESS_REPORT_ID,
            range,
            def.tenantId(),
            def.processDefinitionKey());

    final BusinessValueTargetDto target =
        targetsByDocId.get(targetDocId(def.tenantId(), def.processDefinitionKey()));

    final CycleTimeBlock cycleTime =
        BusinessValueVerdict.cycleTimeBlock(
            toLongMillis(cycleMillis), target == null ? null : target.getCycleTimeTargetMillis());
    final AutomationRateBlock automationRate =
        BusinessValueVerdict.automationRateBlock(
            automationPct, target == null ? null : target.getAutomationRateTargetPct());

    final int targetsSet =
        (cycleTime.getTarget() != null ? 1 : 0) + (automationRate.getTarget() != null ? 1 : 0);
    final int targetsMet =
        (Boolean.TRUE.equals(cycleTime.getMet()) ? 1 : 0)
            + (Boolean.TRUE.equals(automationRate.getMet()) ? 1 : 0);

    return new BusinessValueOverviewDto(
        def.tenantId(),
        def.processDefinitionKey(),
        def.processDefinitionName(),
        range,
        now,
        cycleTime,
        automationRate,
        targetsSet > 0,
        targetsSet,
        targetsMet);
  }

  private Double evaluatePerProcess(
      final String reportId,
      final MetricRange range,
      final String tenantId,
      final String processDefinitionKey) {
    final AdditionalProcessReportEvaluationFilterDto additionalFilters =
        new AdditionalProcessReportEvaluationFilterDto();
    additionalFilters.setFilter(completedInstancesInRolling(range));
    additionalFilters.setDefinitions(
        List.of(new ReportDataDefinitionDto(processDefinitionKey, List.of(tenantId))));

    final SingleReportEvaluationResult<?> evaluationResult =
        (SingleReportEvaluationResult<?>)
            reportEvaluationHandler
                .evaluateReport(
                    ReportEvaluationInfo.builder(reportId)
                        .additionalFilters(additionalFilters)
                        .timezone(ZoneId.of("UTC"))
                        .build())
                .getEvaluationResult();

    final MapCommandResult commandResult =
        (MapCommandResult) evaluationResult.getFirstCommandResult();
    final List<MapResultEntryDto> entries = commandResult.getFirstMeasureData();
    if (entries == null) {
      return null;
    }
    for (final MapResultEntryDto entry : entries) {
      if (processDefinitionKey.equals(entry.getKey())) {
        return entry.getValue();
      }
    }
    return null;
  }

  private List<DefinitionEntry> resolveDefinitions(final BusinessValueOverviewScope scope) {
    if (scope instanceof BusinessValueOverviewScope.Definition def) {
      final String name =
          definitionService
              .getProcessDefinitionWithTenants(def.processDefinitionKey())
              .map(DefinitionWithTenantIdsDto::getName)
              .orElse(def.processDefinitionKey());
      return List.of(new DefinitionEntry(def.tenantId(), def.processDefinitionKey(), name));
    }
    final List<DefinitionWithTenantIdsDto> allDefs =
        definitionService.getAllDefinitionsWithTenants(DefinitionType.PROCESS);
    final List<DefinitionEntry> pairs = new ArrayList<>();
    for (final DefinitionWithTenantIdsDto def : allDefs) {
      final String name = def.getName() != null ? def.getName() : def.getKey();
      for (final String tenantId : def.getTenantIds()) {
        pairs.add(new DefinitionEntry(tenantId, def.getKey(), name));
      }
    }
    return pairs;
  }

  private Map<String, BusinessValueTargetDto> readTargets(final BusinessValueOverviewScope scope) {
    if (scope instanceof BusinessValueOverviewScope.Definition def) {
      final Optional<BusinessValueTargetDto> row =
          targetRepository.getByKey(def.tenantId(), def.processDefinitionKey());
      final Map<String, BusinessValueTargetDto> byId = new HashMap<>(1);
      row.ifPresent(t -> byId.put(targetDocId(t.getTenantId(), t.getProcessDefinitionKey()), t));
      return byId;
    }
    final List<BusinessValueTargetDto> all = targetRepository.scanAll();
    final Map<String, BusinessValueTargetDto> byId = new HashMap<>(all.size());
    for (final BusinessValueTargetDto row : all) {
      byId.put(targetDocId(row.getTenantId(), row.getProcessDefinitionKey()), row);
    }
    return byId;
  }

  private void dispatchWrite(
      final List<BusinessValueOverviewDto> rows,
      final BusinessValueOverviewRefreshMode refreshMode) {
    switch (refreshMode) {
      case SCHEDULER -> overviewWriter.bulkUpsertFromScheduler(rows);
      case TARGET_WRITE -> overviewWriter.bulkUpsertFromTargetWrite(rows);
      default -> throw new IllegalArgumentException("Unsupported refresh mode: " + refreshMode);
    }
  }

  private static String targetDocId(final String tenantId, final String processDefinitionKey) {
    return tenantId + BusinessValueTargetRepository.ID_SEPARATOR + processDefinitionKey;
  }

  private static Long toLongMillis(final Double value) {
    return value == null ? null : Math.round(value);
  }

  private static List<ProcessFilterDto<?>> completedInstancesInRolling(final MetricRange range) {
    final long value;
    final DateUnit unit;
    switch (range) {
      case SEVEN_DAYS -> {
        value = 7L;
        unit = DateUnit.DAYS;
      }
      case THIRTY_DAYS -> {
        value = 30L;
        unit = DateUnit.DAYS;
      }
      case THREE_MONTHS -> {
        value = 3L;
        unit = DateUnit.MONTHS;
      }
      case SIX_MONTHS -> {
        value = 6L;
        unit = DateUnit.MONTHS;
      }
      default -> throw new IllegalArgumentException("Unsupported metric range: " + range);
    }
    return ProcessFilterBuilder.filter()
        .completedInstancesOnly()
        .add()
        .rollingInstanceEndDate()
        .start(value, unit)
        .add()
        .buildList();
  }

  private record DefinitionEntry(
      String tenantId, String processDefinitionKey, String processDefinitionName) {}
}
