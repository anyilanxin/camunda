/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.service;

import io.atomix.cluster.MemberId;
import io.atomix.cluster.messaging.MessagingException.NoSuchMemberException;
import io.camunda.service.exception.ServiceException;
import io.camunda.service.exception.ServiceException.Status;
import io.camunda.zeebe.rebalance.CancelRebalanceResponse;
import io.camunda.zeebe.rebalance.RebalanceErrorResponse;
import io.camunda.zeebe.rebalance.RebalanceOverrides;
import io.camunda.zeebe.rebalance.RebalanceRequestSender;
import io.camunda.zeebe.rebalance.RebalanceStatus;
import io.camunda.zeebe.rebalance.TriggerRebalanceRequest;
import io.camunda.zeebe.util.Either;
import java.net.ConnectException;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeoutException;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

/**
 * Coordinated cluster-wide leadership rebalance, backing the cluster-admin API under {@code
 * /cluster/v2/rebalance}.
 *
 * <p>Wraps {@link RebalanceRequestSender}, translating its coordinator-forwarding {@link Either}
 * results into either a successful, REST-neutral result or a {@link ServiceException} that {@code
 * RequestExecutor}/{@code RestErrorMapper} turn into a v2 {@code ProblemDetail} response. The
 * coordinator remains the sole authority on whether a rebalance or configuration change is already
 * in progress; this service performs no pre-check of its own.
 *
 * <p>The result records here are deliberately independent of {@code zeebe-rebalance}'s own domain
 * types ({@code ClusterBalance}, {@code LivePartitionBalance}, {@code PartitionRebalance}, ...):
 * the gateway REST layer must not depend on that module (see the rebalance module's own
 * dependents), only on {@code service}, so this class is the one place that translates between the
 * two.
 */
@NullMarked
public final class ClusterRebalanceServices {

  private final RebalanceRequestSender rebalanceRequestSender;

  public ClusterRebalanceServices(final RebalanceRequestSender rebalanceRequestSender) {
    this.rebalanceRequestSender = rebalanceRequestSender;
  }

  /**
   * Asks the coordinator to start a cluster-wide rebalance.
   *
   * @param request the overrides for this run, or {@link
   *     ClusterRebalanceRequest#withConfiguredSettings()} to use the configured defaults
   */
  public CompletableFuture<ClusterRebalanceStatus> trigger(final ClusterRebalanceRequest request) {
    final RebalanceOverrides overrides;
    try {
      overrides =
          new RebalanceOverrides(
              request.replicationLagThreshold(),
              request.replicationTimeout(),
              request.maxTransferAttempts(),
              request.leaderWaitTimeout());
    } catch (final IllegalArgumentException e) {
      return CompletableFuture.failedFuture(
          new ServiceException(e.getMessage(), Status.INVALID_ARGUMENT));
    }
    return rebalanceRequestSender
        .triggerRebalance(new TriggerRebalanceRequest(overrides, request.dryRun()))
        .handle(ClusterRebalanceServices::toStatusOrThrow);
  }

  /** Reports the cluster's live leadership balance and the last completed rebalance. */
  public CompletableFuture<ClusterRebalanceStatus> getStatus() {
    return rebalanceRequestSender
        .getRebalanceStatus()
        .handle(ClusterRebalanceServices::toStatusOrThrow);
  }

  /** Asks the coordinator to stop the running rebalance, if any. Always accepted; idempotent. */
  public CompletableFuture<ClusterRebalanceCancellation> cancel() {
    return rebalanceRequestSender
        .cancelRebalance()
        .handle(ClusterRebalanceServices::toCancellationOrThrow);
  }

  // -- coordinator response translation --

  private static ClusterRebalanceStatus toStatusOrThrow(
      final @Nullable Either<RebalanceErrorResponse, RebalanceStatus> response,
      final @Nullable Throwable error) {
    if (error != null) {
      throw toServiceException(error);
    }
    if (response == null) {
      throw noAnswer();
    }
    if (response.isLeft()) {
      throw toServiceException(response.getLeft());
    }
    return toClusterRebalanceStatus(response.get());
  }

  private static ClusterRebalanceCancellation toCancellationOrThrow(
      final @Nullable Either<RebalanceErrorResponse, CancelRebalanceResponse> response,
      final @Nullable Throwable error) {
    if (error != null) {
      throw toServiceException(error);
    }
    if (response == null) {
      throw noAnswer();
    }
    if (response.isLeft()) {
      throw toServiceException(response.getLeft());
    }
    return new ClusterRebalanceCancellation(response.get().wasRunning());
  }

  /** The coordinator was reached, but its response is absent or unusable. */
  private static ServiceException noAnswer() {
    return new ServiceException("The coordinator gave no answer to the request", Status.ABORTED);
  }

  private static ServiceException toServiceException(final RebalanceErrorResponse response) {
    final var status =
        switch (response.code()) {
          case REBALANCE_IN_PROGRESS, CONFIGURATION_CHANGE_IN_PROGRESS -> Status.ALREADY_EXISTS;
          // The forwarding member's view of the configuration is behind, so whoever now
          // coordinates has not been told to this member yet. Retrying is what resolves it.
          case NOT_COORDINATOR -> Status.UNAVAILABLE;
          case INTERNAL_ERROR -> Status.INTERNAL;
        };
    return new ServiceException(response.message(), status);
  }

  /** Maps a failure of the forwarding itself, so the coordinator's own answer never arrived. */
  private static ServiceException toServiceException(final Throwable error) {
    final var cause = unwrap(error);
    if (cause instanceof final ServiceException serviceException) {
      return serviceException;
    }
    final var status =
        switch (cause) {
          case final ConnectException ignored -> Status.UNAVAILABLE;
          case final NoSuchMemberException ignored -> Status.UNAVAILABLE;
          case final TimeoutException ignored -> Status.DEADLINE_EXCEEDED;
          default -> Status.ABORTED;
        };
    return new ServiceException(cause.getMessage(), status);
  }

  private static Throwable unwrap(final Throwable error) {
    if (error instanceof CompletionException && error.getCause() != null) {
      return unwrap(error.getCause());
    }
    return error;
  }

  // -- domain-to-service-neutral mapping --

  private static ClusterRebalanceStatus toClusterRebalanceStatus(final RebalanceStatus status) {
    final var liveBalance = status.liveBalance();
    final var partitions =
        liveBalance.partitions().stream()
            .map(ClusterRebalanceServices::toPartitionBalance)
            .toList();
    final var state =
        switch (liveBalance.state()) {
          case BALANCED -> ClusterBalanceState.BALANCED;
          case BALANCING -> ClusterBalanceState.BALANCING;
          case UNBALANCED -> ClusterBalanceState.UNBALANCED;
        };
    final var lastCompleted = status.lastCompleted();
    return new ClusterRebalanceStatus(
        state, partitions, lastCompleted == null ? null : toCompletedRebalance(lastCompleted));
  }

  private static PartitionBalance toPartitionBalance(
      final io.camunda.zeebe.rebalance.LivePartitionBalance partition) {
    final var state =
        switch (partition.state()) {
          case TRANSFERRING -> PartitionBalanceState.TRANSFERRING;
          case UNBALANCED -> PartitionBalanceState.UNBALANCED;
          case BALANCED -> PartitionBalanceState.BALANCED;
        };
    return new PartitionBalance(
        partition.physicalTenantId(),
        partition.partitionId(),
        nullableBrokerId(partition.currentLeader()),
        partition.desiredLeader().id(),
        state);
  }

  /**
   * Maps zone-aware and non-zoned member ids alike to the broker id string, exactly as the v2
   * topology mapping does ({@code ClusterBrokerInfo.brokerId(broker.brokerId().id())}). {@code
   * MemberId} itself must not leak past this service: {@code zeebe/gateway-rest} does not depend on
   * {@code zeebe-atomix-cluster} at compile time.
   */
  private static @Nullable String nullableBrokerId(final @Nullable MemberId memberId) {
    return memberId == null ? null : memberId.id();
  }

  private static CompletedRebalance toCompletedRebalance(
      final RebalanceStatus.Completed completed) {
    final var result =
        switch (completed.outcome()) {
          case COMPLETED -> RebalanceResult.COMPLETED;
          case CANCELLED -> RebalanceResult.CANCELLED;
          case FAILED -> RebalanceResult.FAILED;
        };
    final var partitions =
        completed.partitions().stream()
            .map(ClusterRebalanceServices::toCompletedPartitionBalance)
            .toList();
    return new CompletedRebalance(
        completed.startedAt(), completed.finishedAt(), result, partitions);
  }

  private static CompletedPartitionBalance toCompletedPartitionBalance(
      final io.camunda.zeebe.rebalance.PartitionRebalance partition) {
    final var outcome = partition.outcome();
    return new CompletedPartitionBalance(
        partition.physicalTenantId(),
        partition.partitionId(),
        outcome == null ? null : toPartitionOutcome(outcome));
  }

  private static PartitionOutcome toPartitionOutcome(
      final io.camunda.zeebe.rebalance.PartitionRebalanceOutcome outcome) {
    return switch (outcome) {
      case TRANSFERRED -> PartitionOutcome.TRANSFERRED;
      case ALREADY_LEADER -> PartitionOutcome.ALREADY_LEADER;
      case NOT_MEMBER -> PartitionOutcome.NOT_MEMBER;
      case NOT_REPLICATING -> PartitionOutcome.NOT_REPLICATING;
      case UNREACHABLE -> PartitionOutcome.UNREACHABLE;
      case NOT_COORDINATOR -> PartitionOutcome.NOT_COORDINATOR;
      case STALE_CONFIGURATION -> PartitionOutcome.STALE_CONFIGURATION;
      case TRANSFER_IN_PROGRESS -> PartitionOutcome.TRANSFER_IN_PROGRESS;
      case LAG_TOO_HIGH -> PartitionOutcome.LAG_TOO_HIGH;
      case LEADER_INITIALIZING -> PartitionOutcome.LEADER_INITIALIZING;
      case CONFIGURATION_CHANGE_IN_PROGRESS -> PartitionOutcome.CONFIGURATION_CHANGE_IN_PROGRESS;
      case PAUSE_FAILED -> PartitionOutcome.PAUSE_FAILED;
      case REPLICATION_TIMED_OUT -> PartitionOutcome.REPLICATION_TIMED_OUT;
      case TIMEOUT_NOW_EXHAUSTED -> PartitionOutcome.TIMEOUT_NOW_EXHAUSTED;
      case LEADER_CHANGED -> PartitionOutcome.LEADER_CHANGED;
      case NO_LEADER -> PartitionOutcome.NO_LEADER;
      case NO_RESPONSE -> PartitionOutcome.NO_RESPONSE;
      case CANCELLED -> PartitionOutcome.CANCELLED;
    };
  }

  // -- REST-neutral request/result types --

  /**
   * What to run one rebalance under, and whether to carry it out at all. REST-neutral counterpart
   * of the generated {@code ClusterRebalanceRequest}; every setting is individually optional.
   */
  public record ClusterRebalanceRequest(
      boolean dryRun,
      @Nullable Long replicationLagThreshold,
      @Nullable Duration replicationTimeout,
      @Nullable Integer maxTransferAttempts,
      @Nullable Duration leaderWaitTimeout) {

    /** An absent request body: use the configured settings, and do not dry-run. */
    public static ClusterRebalanceRequest withConfiguredSettings() {
      return new ClusterRebalanceRequest(false, null, null, null, null);
    }
  }

  /**
   * The cluster's current leadership balance, and the last rebalance to finish. REST-neutral
   * counterpart of the generated {@code ClusterBalanceResponse}.
   */
  public record ClusterRebalanceStatus(
      ClusterBalanceState state,
      List<PartitionBalance> partitions,
      @Nullable CompletedRebalance lastCompletedRebalance) {}

  /** The cluster's aggregate leadership balance. */
  public enum ClusterBalanceState {
    BALANCED,
    BALANCING,
    UNBALANCED
  }

  /**
   * One partition's live leadership balance - where its leadership is, where the current
   * configuration wants it, and whether a rebalance is actively moving it.
   */
  public record PartitionBalance(
      String physicalTenantId,
      int partitionId,
      @Nullable String currentLeader,
      String desiredLeader,
      PartitionBalanceState state) {}

  /** Whether a partition is being actively transferred, unbalanced, or balanced. */
  public enum PartitionBalanceState {
    TRANSFERRING,
    UNBALANCED,
    BALANCED
  }

  /**
   * The last rebalance this coordinator finished. Absent before one has finished, including after
   * the coordinating role has moved to another broker.
   */
  public record CompletedRebalance(
      Instant startedAt,
      Instant finishedAt,
      RebalanceResult result,
      List<CompletedPartitionBalance> partitions) {}

  /** How a completed rebalance ended. */
  public enum RebalanceResult {
    COMPLETED,
    CANCELLED,
    FAILED
  }

  /** What became of one partition in a completed rebalance. */
  public record CompletedPartitionBalance(
      String physicalTenantId, int partitionId, @Nullable PartitionOutcome outcome) {}

  /**
   * A single partition's exact terminal outcome within a completed rebalance. Mirrors {@code
   * zeebe-rebalance}'s {@code PartitionRebalanceOutcome} one for one.
   */
  public enum PartitionOutcome {
    TRANSFERRED,
    ALREADY_LEADER,
    NOT_MEMBER,
    NOT_REPLICATING,
    UNREACHABLE,
    NOT_COORDINATOR,
    STALE_CONFIGURATION,
    TRANSFER_IN_PROGRESS,
    LAG_TOO_HIGH,
    LEADER_INITIALIZING,
    CONFIGURATION_CHANGE_IN_PROGRESS,
    PAUSE_FAILED,
    REPLICATION_TIMED_OUT,
    TIMEOUT_NOW_EXHAUSTED,
    LEADER_CHANGED,
    NO_LEADER,
    NO_RESPONSE,
    CANCELLED
  }

  /** Response to a rebalance cancellation request. */
  public record ClusterRebalanceCancellation(boolean wasRunning) {}
}
