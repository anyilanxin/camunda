/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.gateway.rest.controller;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import io.camunda.service.ClusterRebalanceServices;
import io.camunda.service.ClusterRebalanceServices.ClusterBalanceState;
import io.camunda.service.ClusterRebalanceServices.ClusterRebalanceCancellation;
import io.camunda.service.ClusterRebalanceServices.ClusterRebalanceRequest;
import io.camunda.service.ClusterRebalanceServices.ClusterRebalanceStatus;
import io.camunda.service.ClusterRebalanceServices.CompletedPartitionBalance;
import io.camunda.service.ClusterRebalanceServices.CompletedRebalance;
import io.camunda.service.ClusterRebalanceServices.PartitionBalance;
import io.camunda.service.ClusterRebalanceServices.PartitionBalanceState;
import io.camunda.service.ClusterRebalanceServices.PartitionOutcome;
import io.camunda.service.ClusterRebalanceServices.RebalanceResult;
import io.camunda.service.exception.ServiceException;
import io.camunda.service.exception.ServiceException.Status;
import io.camunda.service.registry.ServiceRegistry;
import io.camunda.zeebe.gateway.rest.RestControllerTest;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.mockito.ArgumentCaptor;
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.json.JsonCompareMode;

@WebMvcTest(ClusterRebalanceController.class)
class ClusterRebalanceControllerTest extends RestControllerTest {

  private static final String REBALANCE_URL = "/cluster/v2/rebalance";

  @MockitoBean ClusterRebalanceServices clusterRebalanceServices;
  @MockitoBean ServiceRegistry serviceRegistry;

  @BeforeEach
  void setup() {
    when(serviceRegistry.clusterRebalanceServices()).thenReturn(clusterRebalanceServices);
  }

  // -- POST --

  @Test
  void shouldTriggerWithConfiguredDefaultsWhenNoBodyIsGiven() {
    // given
    when(clusterRebalanceServices.trigger(ClusterRebalanceRequest.withConfiguredSettings()))
        .thenReturn(CompletableFuture.completedFuture(idleStatus()));

    // when / then
    webClient.post().uri(REBALANCE_URL).exchange().expectStatus().isAccepted();

    verify(clusterRebalanceServices).trigger(ClusterRebalanceRequest.withConfiguredSettings());
  }

  @Test
  void shouldMapEveryOverrideOnTrigger() {
    // given
    final var captor = ArgumentCaptor.forClass(ClusterRebalanceRequest.class);
    when(clusterRebalanceServices.trigger(captor.capture()))
        .thenReturn(CompletableFuture.completedFuture(idleStatus()));

    // when
    webClient
        .post()
        .uri(REBALANCE_URL)
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue(
            """
            {
              "dryRun": false,
              "replicationLagThreshold": 8388608,
              "replicationTimeout": "PT10S",
              "maxTransferAttempts": 3,
              "leaderWaitTimeout": "PT1M"
            }
            """)
        .exchange()
        .expectStatus()
        .isAccepted();

    // then
    assertThat(captor.getValue())
        .isEqualTo(
            new ClusterRebalanceRequest(
                false,
                8388608L,
                java.time.Duration.ofSeconds(10),
                3,
                java.time.Duration.ofMinutes(1)));
  }

  @Test
  void shouldPreserveDryRunSemantics() {
    // given
    final var captor = ArgumentCaptor.forClass(ClusterRebalanceRequest.class);
    when(clusterRebalanceServices.trigger(captor.capture()))
        .thenReturn(CompletableFuture.completedFuture(idleStatus()));

    // when
    webClient
        .post()
        .uri(REBALANCE_URL)
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue("{\"dryRun\": true}")
        .exchange()
        .expectStatus()
        .isAccepted();

    // then
    assertThat(captor.getValue().dryRun()).isTrue();
  }

  @Test
  void shouldRejectAnInvalidDurationSyntax() {
    // when / then
    webClient
        .post()
        .uri(REBALANCE_URL)
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue("{\"replicationTimeout\": \"not-a-duration\"}")
        .exchange()
        .expectStatus()
        .isBadRequest();
  }

  @ParameterizedTest
  @MethodSource("zeroOrNegativeDurations")
  void shouldRejectAZeroOrNegativeDuration(final String field, final String value) {
    // when / then
    webClient
        .post()
        .uri(REBALANCE_URL)
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue("{\"%s\": \"%s\"}".formatted(field, value))
        .exchange()
        .expectStatus()
        .isBadRequest();
  }

  private static List<Arguments> zeroOrNegativeDurations() {
    return List.of(
        Arguments.of("replicationTimeout", "PT0S"),
        Arguments.of("replicationTimeout", "-PT10S"),
        Arguments.of("leaderWaitTimeout", "PT0S"),
        Arguments.of("leaderWaitTimeout", "-PT1M"));
  }

  @Test
  void shouldRejectANonPositiveMaxTransferAttempts() {
    // when / then
    webClient
        .post()
        .uri(REBALANCE_URL)
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue("{\"maxTransferAttempts\": 0}")
        .exchange()
        .expectStatus()
        .isBadRequest();
  }

  @Test
  void shouldRejectANegativeReplicationLagThreshold() {
    // when / then
    webClient
        .post()
        .uri(REBALANCE_URL)
        .contentType(MediaType.APPLICATION_JSON)
        .bodyValue("{\"replicationLagThreshold\": -1}")
        .exchange()
        .expectStatus()
        .isBadRequest();
  }

  // -- GET --

  @Test
  void shouldReportTheCompleteLiveBalanceAndCompletedHistory() {
    // given
    final var status =
        new ClusterRebalanceStatus(
            ClusterBalanceState.UNBALANCED,
            List.of(
                new PartitionBalance("default", 1, "0", "1", PartitionBalanceState.TRANSFERRING)),
            new CompletedRebalance(
                Instant.EPOCH,
                Instant.EPOCH.plusSeconds(5),
                RebalanceResult.COMPLETED,
                List.of(
                    new CompletedPartitionBalance("default", 2, PartitionOutcome.TRANSFERRED))));
    when(clusterRebalanceServices.getStatus())
        .thenReturn(CompletableFuture.completedFuture(status));

    // when / then
    webClient
        .get()
        .uri(REBALANCE_URL)
        .exchange()
        .expectStatus()
        .isOk()
        .expectBody()
        .json(
            """
            {
              "state": "UNBALANCED",
              "partitions": [
                { "partitionId": 1, "physicalTenantId": "default", "currentLeader": "0", "desiredLeader": "1", "state": "TRANSFERRING" }
              ],
              "lastCompletedRebalance": {
                "startedAt": "1970-01-01T00:00:00.000Z",
                "finishedAt": "1970-01-01T00:00:05.000Z",
                "result": "COMPLETED",
                "partitions": [
                  { "partitionId": 2, "physicalTenantId": "default", "result": "TRANSFERRED" }
                ]
              }
            }
            """,
            JsonCompareMode.STRICT);
  }

  @Test
  void shouldOmitCompletedHistoryWhenAbsent() {
    // given
    when(clusterRebalanceServices.getStatus())
        .thenReturn(CompletableFuture.completedFuture(idleStatus()));

    // when / then
    webClient
        .get()
        .uri(REBALANCE_URL)
        .exchange()
        .expectStatus()
        .isOk()
        .expectBody()
        .json(
            """
            {
              "state": "BALANCED",
              "partitions": [],
              "lastCompletedRebalance": null
            }
            """,
            JsonCompareMode.STRICT);
  }

  @Test
  void shouldOmitCurrentLeaderWhenAbsent() {
    // given
    final var status =
        new ClusterRebalanceStatus(
            ClusterBalanceState.UNBALANCED,
            List.of(
                new PartitionBalance("default", 1, null, "1", PartitionBalanceState.UNBALANCED)),
            null);
    when(clusterRebalanceServices.getStatus())
        .thenReturn(CompletableFuture.completedFuture(status));

    // when / then
    webClient
        .get()
        .uri(REBALANCE_URL)
        .exchange()
        .expectStatus()
        .isOk()
        .expectBody()
        .json(
            """
            {
              "state": "UNBALANCED",
              "partitions": [
                { "partitionId": 1, "physicalTenantId": "default", "currentLeader": null, "desiredLeader": "1", "state": "UNBALANCED" }
              ],
              "lastCompletedRebalance": null
            }
            """,
            JsonCompareMode.STRICT);
  }

  @ParameterizedTest
  @MethodSource("allPartitionOutcomes")
  void shouldMapEveryCompletedPartitionOutcomeToTheDocumentedEnum(
      final PartitionOutcome outcome, final String documented) {
    // given
    final var status =
        new ClusterRebalanceStatus(
            ClusterBalanceState.BALANCED,
            List.of(),
            new CompletedRebalance(
                Instant.EPOCH,
                Instant.EPOCH,
                RebalanceResult.COMPLETED,
                List.of(new CompletedPartitionBalance("default", 1, outcome))));
    when(clusterRebalanceServices.getStatus())
        .thenReturn(CompletableFuture.completedFuture(status));

    // when / then
    webClient
        .get()
        .uri(REBALANCE_URL)
        .exchange()
        .expectStatus()
        .isOk()
        .expectBody()
        .jsonPath("$.lastCompletedRebalance.partitions[0].result")
        .isEqualTo(documented);
  }

  private static List<Arguments> allPartitionOutcomes() {
    return List.of(
        Arguments.of(PartitionOutcome.TRANSFERRED, "TRANSFERRED"),
        Arguments.of(PartitionOutcome.ALREADY_LEADER, "ALREADY_LEADER"),
        Arguments.of(PartitionOutcome.NOT_MEMBER, "NOT_MEMBER"),
        Arguments.of(PartitionOutcome.NOT_REPLICATING, "NOT_REPLICATING"),
        Arguments.of(PartitionOutcome.UNREACHABLE, "UNREACHABLE"),
        Arguments.of(PartitionOutcome.NOT_COORDINATOR, "NOT_COORDINATOR"),
        Arguments.of(PartitionOutcome.STALE_CONFIGURATION, "STALE_CONFIGURATION"),
        Arguments.of(PartitionOutcome.TRANSFER_IN_PROGRESS, "TRANSFER_IN_PROGRESS"),
        Arguments.of(PartitionOutcome.LAG_TOO_HIGH, "LAG_TOO_HIGH"),
        Arguments.of(PartitionOutcome.LEADER_INITIALIZING, "LEADER_INITIALIZING"),
        Arguments.of(
            PartitionOutcome.CONFIGURATION_CHANGE_IN_PROGRESS, "CONFIGURATION_CHANGE_IN_PROGRESS"),
        Arguments.of(PartitionOutcome.PAUSE_FAILED, "PAUSE_FAILED"),
        Arguments.of(PartitionOutcome.REPLICATION_TIMED_OUT, "REPLICATION_TIMED_OUT"),
        Arguments.of(PartitionOutcome.TIMEOUT_NOW_EXHAUSTED, "TIMEOUT_NOW_EXHAUSTED"),
        Arguments.of(PartitionOutcome.LEADER_CHANGED, "LEADER_CHANGED"),
        Arguments.of(PartitionOutcome.NO_LEADER, "NO_LEADER"),
        Arguments.of(PartitionOutcome.NO_RESPONSE, "NO_RESPONSE"),
        Arguments.of(PartitionOutcome.CANCELLED, "CANCELLED"));
  }

  @ParameterizedTest
  @MethodSource("allBalanceStates")
  void shouldMapEveryClusterBalanceStateToTheDocumentedEnum(
      final ClusterBalanceState state, final String documented) {
    // given
    when(clusterRebalanceServices.getStatus())
        .thenReturn(
            CompletableFuture.completedFuture(new ClusterRebalanceStatus(state, List.of(), null)));

    // when / then
    webClient
        .get()
        .uri(REBALANCE_URL)
        .exchange()
        .expectStatus()
        .isOk()
        .expectBody()
        .jsonPath("$.state")
        .isEqualTo(documented);
  }

  private static List<Arguments> allBalanceStates() {
    return List.of(
        Arguments.of(ClusterBalanceState.BALANCED, "BALANCED"),
        Arguments.of(ClusterBalanceState.BALANCING, "BALANCING"),
        Arguments.of(ClusterBalanceState.UNBALANCED, "UNBALANCED"));
  }

  // -- DELETE --

  @Test
  void shouldReportThatARunningRebalanceWasCancelled() {
    // given
    when(clusterRebalanceServices.cancel())
        .thenReturn(CompletableFuture.completedFuture(new ClusterRebalanceCancellation(true)));

    // when / then
    webClient
        .delete()
        .uri(REBALANCE_URL)
        .exchange()
        .expectStatus()
        .isOk()
        .expectBody()
        .jsonPath("$.wasRunning")
        .isEqualTo(true);
  }

  @Test
  void shouldReportThatNoRebalanceWasRunningToCancel() {
    // given
    when(clusterRebalanceServices.cancel())
        .thenReturn(CompletableFuture.completedFuture(new ClusterRebalanceCancellation(false)));

    // when / then
    webClient
        .delete()
        .uri(REBALANCE_URL)
        .exchange()
        .expectStatus()
        .isOk()
        .expectBody()
        .jsonPath("$.wasRunning")
        .isEqualTo(false);
  }

  // -- coordinator/forwarding error mapping --

  @Test
  void shouldMapAConflictToHttp409() {
    // given
    when(clusterRebalanceServices.trigger(ClusterRebalanceRequest.withConfiguredSettings()))
        .thenReturn(
            CompletableFuture.failedFuture(
                new ServiceException("a rebalance is already running", Status.ALREADY_EXISTS)));

    // when / then
    webClient.post().uri(REBALANCE_URL).exchange().expectStatus().isEqualTo(HttpStatus.CONFLICT);
  }

  @Test
  void shouldMapAnUnavailableCoordinatorToHttp503() {
    // given
    when(clusterRebalanceServices.getStatus())
        .thenReturn(
            CompletableFuture.failedFuture(
                new ServiceException("no coordinator is available", Status.UNAVAILABLE)));

    // when / then
    webClient
        .get()
        .uri(REBALANCE_URL)
        .exchange()
        .expectStatus()
        .isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
  }

  @Test
  void shouldMapATimeoutToHttp504() {
    // given
    when(clusterRebalanceServices.getStatus())
        .thenReturn(
            CompletableFuture.failedFuture(
                new ServiceException(
                    "the coordinator did not answer in time", Status.DEADLINE_EXCEEDED)));

    // when / then
    webClient
        .get()
        .uri(REBALANCE_URL)
        .exchange()
        .expectStatus()
        .isEqualTo(HttpStatus.GATEWAY_TIMEOUT);
  }

  @Test
  void shouldMapAnInternalCoordinatorFailureToHttp500() {
    // given
    when(clusterRebalanceServices.cancel())
        .thenReturn(
            CompletableFuture.failedFuture(
                new ServiceException("the coordinator failed internally", Status.INTERNAL)));

    // when / then
    webClient
        .delete()
        .uri(REBALANCE_URL)
        .exchange()
        .expectStatus()
        .isEqualTo(HttpStatus.INTERNAL_SERVER_ERROR);
  }

  @Test
  void shouldMapAnUnusableCoordinatorReplyToHttp502() {
    // given
    when(clusterRebalanceServices.cancel())
        .thenReturn(
            CompletableFuture.failedFuture(
                new ServiceException("the coordinator gave no answer", Status.ABORTED)));

    // when / then
    webClient
        .delete()
        .uri(REBALANCE_URL)
        .exchange()
        .expectStatus()
        .isEqualTo(HttpStatus.BAD_GATEWAY);
  }

  private static ClusterRebalanceStatus idleStatus() {
    return new ClusterRebalanceStatus(ClusterBalanceState.BALANCED, List.of(), null);
  }
}
