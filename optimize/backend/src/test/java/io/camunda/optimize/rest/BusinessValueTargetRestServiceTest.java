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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.exc.UnrecognizedPropertyException;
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
    // given
    final BusinessValueTargetResponseDto expected =
        new BusinessValueTargetResponseDto(TENANT, PROCESS_KEY, null, 85, null, null);
    when(targetService.readTarget(USER, TENANT, PROCESS_KEY)).thenReturn(expected);

    // when
    final BusinessValueTargetResponseDto response =
        restService.getTarget(TENANT, PROCESS_KEY, request);

    // then
    assertThat(response).isSameAs(expected);
    verify(targetService).readTarget(USER, TENANT, PROCESS_KEY);
  }

  @Test
  void shouldDelegatePutToService() {
    // given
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

    // when
    final BusinessValueTargetResponseDto response =
        restService.putTarget(TENANT, PROCESS_KEY, body, request);

    // then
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

  @Test
  void shouldRejectRequestBodyThatCarriesVolumeTarget() throws Exception {
    // The @JsonIgnoreProperties(ignoreUnknown = false) contract on the request DTO is the guard
    // that turns any v1-descoped field (notably volumeTarget) into a 400 via Optimize's
    // JsonExceptionMapper. This test locks that contract at the DTO level so a future edit that
    // relaxes the annotation is caught here rather than surfacing as an unexpected 200 in
    // production.
    final String json =
        "{ \"cycleTimeTarget\": { \"value\": 8, \"unit\": \"hours\" }, "
            + "\"automationRateTargetPct\": 85, "
            + "\"volumeTarget\": 1500 }";
    final ObjectMapper mapper = new ObjectMapper();

    assertThatThrownBy(() -> mapper.readValue(json, BusinessValueTargetUpsertRequestDto.class))
        .isInstanceOf(UnrecognizedPropertyException.class);
  }
}
