/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.optimize.service.businessvalue;

import org.apache.commons.lang3.StringUtils;

/**
 * Compute scope for a {@link BusinessValueOverviewComputeService#computeOverviewRows} invocation.
 * Scheduler sweeps pass {@link All}; target-write and stale-read backstop paths pass {@link
 * Definition} for a single {@code (tenantId, processDefinitionKey)} pair.
 */
public sealed interface BusinessValueOverviewScope
    permits BusinessValueOverviewScope.All, BusinessValueOverviewScope.Definition {

  All ALL = new All();

  static BusinessValueOverviewScope all() {
    return ALL;
  }

  static BusinessValueOverviewScope definition(
      final String tenantId, final String processDefinitionKey) {
    return new Definition(tenantId, processDefinitionKey);
  }

  final class All implements BusinessValueOverviewScope {
    private All() {}
  }

  record Definition(String tenantId, String processDefinitionKey)
      implements BusinessValueOverviewScope {
    public Definition {
      if (StringUtils.isBlank(tenantId)) {
        throw new IllegalArgumentException(
            "tenantId must not be null or blank on a business-value overview scope");
      }
      if (StringUtils.isBlank(processDefinitionKey)) {
        throw new IllegalArgumentException(
            "processDefinitionKey must not be null or blank on a business-value overview scope");
      }
    }
  }
}
