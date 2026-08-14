/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.optimize.rest;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.camunda.optimize.dto.optimize.query.businessvalue.BusinessValueTargetResponseDto;
import io.camunda.optimize.dto.optimize.query.businessvalue.BusinessValueTargetUpsertRequestDto;
import io.camunda.optimize.dto.optimize.query.businessvalue.CycleTimeTargetDto;
import io.camunda.optimize.dto.optimize.query.report.single.configuration.target_value.TargetValueUnit;
import io.camunda.optimize.rest.exceptions.ForbiddenException;
import io.camunda.optimize.service.businessvalue.BusinessValueTargetService;
import io.camunda.optimize.service.security.SessionService;
import jakarta.servlet.http.HttpServletRequest;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class BusinessValueTargetRestServiceTest {

  private static final String USER = "demo";
  private static final String TENANT = "tenant-a";
  private static final String PROCESS_KEY = "invoice-automation";

  private BusinessValueTargetService targetService;
  private SessionService sessionService;
  private HttpServletRequest request;
  private BusinessValueTargetRestService restService;

  @BeforeEach
  void setUp() {
    targetService = mock(BusinessValueTargetService.class);
    sessionService = mock(SessionService.class);
    request = mock(HttpServletRequest.class);
    when(sessionService.getRequestUserOrFailNotAuthorized(any())).thenReturn(USER);
    restService = new BusinessValueTargetRestService(targetService, sessionService);
  }

  @Test
  void shouldDelegateGetToService() {
    final BusinessValueTargetResponseDto expected =
        new BusinessValueTargetResponseDto(TENANT, PROCESS_KEY, null, 85, null, null);
    when(targetService.readTarget(USER, TENANT, PROCESS_KEY)).thenReturn(expected);

    final BusinessValueTargetResponseDto response =
        restService.getTarget(TENANT, PROCESS_KEY, request);

    assertThat(response).isSameAs(expected);
    verify(targetService).readTarget(USER, TENANT, PROCESS_KEY);
  }

  @Test
  void shouldDelegatePutToService() {
    final BusinessValueTargetUpsertRequestDto body =
        new BusinessValueTargetUpsertRequestDto(
            new CycleTimeTargetDto(8L, TargetValueUnit.HOURS, null), 85);
    final BusinessValueTargetResponseDto expected =
        new BusinessValueTargetResponseDto(
            TENANT,
            PROCESS_KEY,
            new CycleTimeTargetDto(8L, TargetValueUnit.HOURS, 28_800_000L),
            85,
            null,
            USER);
    when(targetService.upsertTarget(USER, TENANT, PROCESS_KEY, body)).thenReturn(expected);

    final BusinessValueTargetResponseDto response =
        restService.putTarget(TENANT, PROCESS_KEY, body, request);

    assertThat(response).isSameAs(expected);
    verify(targetService).upsertTarget(USER, TENANT, PROCESS_KEY, body);
  }

  @Test
  void shouldPropagateForbiddenFromService() {
    when(targetService.readTarget(USER, TENANT, PROCESS_KEY))
        .thenThrow(new ForbiddenException("nope"));

    assertThatThrownBy(() -> restService.getTarget(TENANT, PROCESS_KEY, request))
        .isInstanceOf(ForbiddenException.class);
  }
}
