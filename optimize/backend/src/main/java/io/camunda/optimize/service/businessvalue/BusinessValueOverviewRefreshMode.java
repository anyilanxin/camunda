/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.optimize.service.businessvalue;

/**
 * Refresh policy for a {@link BusinessValueOverviewComputeService#computeOverviewRows} invocation.
 * Scheduler sweeps use {@link #SCHEDULER} (async refresh, freshness bounded by tick interval
 * anyway); target-write recompute uses {@link #TARGET_WRITE} (immediate refresh so the caller's
 * next {@code /overview} reflects the new target).
 */
public enum BusinessValueOverviewRefreshMode {
  SCHEDULER,
  TARGET_WRITE
}
