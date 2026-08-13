/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.optimize.dto.optimize.query.businessvalue;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

/**
 * Request body for {@code PUT /business-value/targets/{tenantId}/{processKey}}. Strict
 * deserialization: any unknown top-level property (notably {@code volumeTarget}) yields a {@code
 * 400} so the v1 descope is unambiguous at the API boundary and its later reintroduction is a
 * conscious contract change.
 *
 * <p>Either field may be {@code null} — that clears the corresponding KPI's target. Both being
 * {@code null} is a valid "clear both" upsert.
 */
@JsonIgnoreProperties(ignoreUnknown = false)
public record BusinessValueTargetUpsertRequestDto(
    CycleTimeTargetDto cycleTimeTarget, Integer automationRateTargetPct) {}
