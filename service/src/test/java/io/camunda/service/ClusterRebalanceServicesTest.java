/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import io.atomix.cluster.MemberId;
import io.atomix.cluster.messaging.MessagingException.NoSuchMemberException;
import io.camunda.service.ClusterRebalanceServices.ClusterBalanceState;
import io.camunda.service.ClusterRebalanceServices.ClusterRebalanceRequest;
import io.camunda.service.ClusterRebalanceServices.PartitionBalanceState;
import io.camunda.service.ClusterRebalanceServices.PartitionOutcome;
import io.camunda.service.ClusterRebalanceServices.RebalanceResult;
import io.camunda.service.exception.ServiceException;
import io.camunda.service.exception.ServiceException.Status;
import io.camunda.zeebe.rebalance.CancelRebalanceResponse;
import io.camunda.zeebe.rebalance.ClusterBalance;
import io.camunda.zeebe.rebalance.LivePartitionBalance;
import io.camunda.zeebe.rebalance.PartitionRebalance;
import io.camunda.zeebe.rebalance.PartitionRebalanceOutcome;
import io.camunda.zeebe.rebalance.RebalanceErrorResponse;
import io.camunda.zeebe.rebalance.RebalanceErrorResponse.RebalanceErrorCode;
import io.camunda.zeebe.rebalance.RebalanceOutcome;
import io.camunda.zeebe.rebalance.RebalanceRequestSender;
import io.camunda.zeebe.rebalance.RebalanceStatus;
import io.camunda.zeebe.util.Either;
import java.net.ConnectException;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeoutException;
import org.junit.jupiter.api.Test;

final class ClusterRebalanceServicesTest {

  private final RebalanceRequestSender sender = mock(RebalanceRequestSender.class);
  private final ClusterRebalanceServices services = new ClusterRebalanceServices(sender);

  // -- trigger --

  @Test
  void shouldTriggerWithConfiguredSettingsWhenNoOverrideIsGiven() {
    // given
    when(sender.triggerRebalance(
            new io.camunda.zeebe.rebalance.TriggerRebalanceRequest(
                io.camunda.zeebe.rebalance.RebalanceOverrides.none(), false)))
        .thenReturn(CompletableFuture.completedFuture(Either.right(RebalanceStatus.idle())));

    // when
    final var result = services.trigger(ClusterRebalanceRequest.withConfiguredSettings()).join();

    // then
    assertThat(result.state()).isEqualTo(ClusterBalanceState.BALANCED);
    assertThat(result.partitions()).isEmpty();
    assertThat(result.lastCompletedRebalance()).isNull();
  }

  @Test
  void shouldRejectANegativeReplicationLagThreshold() {
    // when / then
    assertThatThrownBy(
            () ->
                services.trigger(new ClusterRebalanceRequest(false, -1L, null, null, null)).join())
        .cause()
        .isInstanceOf(ServiceException.class)
        .extracting(t -> ((ServiceException) t).getStatus())
        .isEqualTo(Status.INVALID_ARGUMENT);
  }

  @Test
  void shouldRejectANonPositiveMaxTransferAttempts() {
    // when / then
    assertThatThrownBy(
            () -> services.trigger(new ClusterRebalanceRequest(false, null, null, 0, null)).join())
        .cause()
        .isInstanceOf(ServiceException.class)
        .extracting(t -> ((ServiceException) t).getStatus())
        .isEqualTo(Status.INVALID_ARGUMENT);
  }

  // -- live balance mapping --

  @Test
  void shouldKeepPartitionsOfDifferentTenantsWithTheSameNumericIdDistinct() {
    // given
    final var memberA = MemberId.from("0");
    final var memberB = MemberId.from("1");
    final var liveBalance =
        ClusterBalance.of(
            List.of(
                new LivePartitionBalance(
                    "tenant-a", 1, memberA, memberB, LivePartitionBalance.State.UNBALANCED),
                new LivePartitionBalance(
                    "tenant-b", 1, memberB, memberB, LivePartitionBalance.State.BALANCED)));
    final var completed =
        new RebalanceStatus.Completed(
            1L,
            RebalanceOutcome.COMPLETED,
            false,
            List.of(
                PartitionRebalance.pending("tenant-a", 1, memberA, memberB)
                    .completed(PartitionRebalanceOutcome.TRANSFERRED),
                PartitionRebalance.alreadyLeader("tenant-b", 1, memberB)),
            Instant.EPOCH,
            Instant.EPOCH.plusSeconds(1));
    givenRebalanceStatus(new RebalanceStatus(null, completed, liveBalance));

    // when
    final var result = services.getStatus().join();

    // then
    assertThat(result.partitions())
        .extracting(p -> p.physicalTenantId() + "/" + p.partitionId(), p -> p.state())
        .containsExactlyInAnyOrder(
            org.assertj.core.groups.Tuple.tuple("tenant-a/1", PartitionBalanceState.UNBALANCED),
            org.assertj.core.groups.Tuple.tuple("tenant-b/1", PartitionBalanceState.BALANCED));
    assertThat(result.lastCompletedRebalance().partitions())
        .extracting(p -> p.physicalTenantId() + "/" + p.partitionId(), p -> p.outcome())
        .containsExactlyInAnyOrder(
            org.assertj.core.groups.Tuple.tuple("tenant-a/1", PartitionOutcome.TRANSFERRED),
            org.assertj.core.groups.Tuple.tuple("tenant-b/1", PartitionOutcome.ALREADY_LEADER));
  }

  @Test
  void shouldReportAPlannedPartitionWithNoOutcomeForADryRun() {
    // given - a dry run never executes, so its plan's partitions stay PENDING with no outcome
    final var memberA = MemberId.from("0");
    final var memberB = MemberId.from("1");
    final var completed =
        new RebalanceStatus.Completed(
            1L,
            RebalanceOutcome.COMPLETED,
            true,
            List.of(PartitionRebalance.pending("tenant-a", 1, memberA, memberB)),
            Instant.EPOCH,
            Instant.EPOCH.plusSeconds(1));
    givenRebalanceStatus(new RebalanceStatus(null, completed, ClusterBalance.of(List.of())));

    // when
    final var result = services.getStatus().join();

    // then
    assertThat(result.lastCompletedRebalance().partitions().getFirst().outcome()).isNull();
  }

  @Test
  void shouldKeepCurrentLeaderAbsentWhenThePartitionHasNoLeader() {
    // given
    final var desired = MemberId.from("1");
    final var liveBalance =
        ClusterBalance.of(
            List.of(
                new LivePartitionBalance(
                    "default", 1, null, desired, LivePartitionBalance.State.UNBALANCED)));
    givenRebalanceStatus(new RebalanceStatus(null, null, liveBalance));

    // when
    final var result = services.getStatus().join();

    // then
    assertThat(result.partitions().getFirst().currentLeader()).isNull();
    assertThat(result.partitions().getFirst().desiredLeader()).isEqualTo("1");
  }

  @Test
  void shouldMapEveryCompletedRebalanceOutcome() {
    // given
    for (final var outcome : RebalanceOutcome.values()) {
      final var completed =
          new RebalanceStatus.Completed(
              1L, outcome, false, List.of(), Instant.EPOCH, Instant.EPOCH.plusSeconds(1));
      givenRebalanceStatus(new RebalanceStatus(null, completed, ClusterBalance.of(List.of())));

      // when
      final var result = services.getStatus().join();

      // then
      final var expected =
          switch (outcome) {
            case COMPLETED -> RebalanceResult.COMPLETED;
            case CANCELLED -> RebalanceResult.CANCELLED;
            case FAILED -> RebalanceResult.FAILED;
          };
      assertThat(result.lastCompletedRebalance().result()).isEqualTo(expected);
    }
  }

  // -- cancel --

  @Test
  void shouldReportWhetherCancellationStoppedARunningRebalance() {
    // given
    when(sender.cancelRebalance())
        .thenReturn(
            CompletableFuture.completedFuture(Either.right(new CancelRebalanceResponse(true))));

    // when
    final var result = services.cancel().join();

    // then
    assertThat(result.wasRunning()).isTrue();
  }

  // -- coordinator error translation --

  @Test
  void shouldMapRebalanceInProgressToAlreadyExists() {
    assertConflict(RebalanceErrorCode.REBALANCE_IN_PROGRESS);
  }

  @Test
  void shouldMapConfigurationChangeInProgressToAlreadyExists() {
    assertConflict(RebalanceErrorCode.CONFIGURATION_CHANGE_IN_PROGRESS);
  }

  private void assertConflict(final RebalanceErrorCode code) {
    // given
    when(sender.getRebalanceStatus())
        .thenReturn(
            CompletableFuture.completedFuture(
                Either.left(new RebalanceErrorResponse(code, "conflict"))));

    // when / then
    assertThatThrownBy(() -> services.getStatus().join())
        .cause()
        .isInstanceOf(ServiceException.class)
        .extracting(t -> ((ServiceException) t).getStatus())
        .isEqualTo(Status.ALREADY_EXISTS);
  }

  @Test
  void shouldMapNotCoordinatorToUnavailable() {
    // given
    when(sender.getRebalanceStatus())
        .thenReturn(
            CompletableFuture.completedFuture(
                Either.left(
                    new RebalanceErrorResponse(
                        RebalanceErrorCode.NOT_COORDINATOR, "not the coordinator"))));

    // when / then
    assertThatThrownBy(() -> services.getStatus().join())
        .cause()
        .isInstanceOf(ServiceException.class)
        .extracting(t -> ((ServiceException) t).getStatus())
        .isEqualTo(Status.UNAVAILABLE);
  }

  @Test
  void shouldMapCoordinatorInternalErrorToInternal() {
    // given
    when(sender.getRebalanceStatus())
        .thenReturn(
            CompletableFuture.completedFuture(
                Either.left(
                    new RebalanceErrorResponse(RebalanceErrorCode.INTERNAL_ERROR, "boom"))));

    // when / then
    assertThatThrownBy(() -> services.getStatus().join())
        .cause()
        .isInstanceOf(ServiceException.class)
        .extracting(t -> ((ServiceException) t).getStatus())
        .isEqualTo(Status.INTERNAL);
  }

  @Test
  void shouldMapAConnectExceptionToUnavailable() {
    givenForwardingFailure(new ConnectException("connection refused"), Status.UNAVAILABLE);
  }

  @Test
  void shouldMapANoSuchMemberExceptionToUnavailable() {
    givenForwardingFailure(new NoSuchMemberException("gone"), Status.UNAVAILABLE);
  }

  @Test
  void shouldMapATimeoutExceptionToDeadlineExceeded() {
    givenForwardingFailure(new TimeoutException("too slow"), Status.DEADLINE_EXCEEDED);
  }

  @Test
  void shouldMapAnUnknownForwardingFailureToAborted() {
    givenForwardingFailure(new RuntimeException("mystery"), Status.ABORTED);
  }

  private void givenForwardingFailure(final Throwable cause, final Status expected) {
    // given
    when(sender.getRebalanceStatus()).thenReturn(CompletableFuture.failedFuture(cause));

    // when / then
    assertThatThrownBy(() -> services.getStatus().join())
        .cause()
        .isInstanceOf(ServiceException.class)
        .extracting(t -> ((ServiceException) t).getStatus())
        .isEqualTo(expected);
  }

  @Test
  void shouldMapAMissingCoordinatorReplyToAborted() {
    // given
    when(sender.cancelRebalance()).thenReturn(CompletableFuture.completedFuture(null));

    // when / then
    assertThatThrownBy(() -> services.cancel().join())
        .cause()
        .isInstanceOf(ServiceException.class)
        .extracting(t -> ((ServiceException) t).getStatus())
        .isEqualTo(Status.ABORTED);
  }

  private void givenRebalanceStatus(final RebalanceStatus status) {
    when(sender.getRebalanceStatus())
        .thenReturn(CompletableFuture.completedFuture(Either.right(status)));
  }
}
