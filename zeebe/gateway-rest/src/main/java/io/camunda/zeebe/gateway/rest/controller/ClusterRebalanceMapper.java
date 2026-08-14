/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.gateway.rest.controller;

import io.camunda.gateway.mapping.http.ResponseMapper;
import io.camunda.gateway.protocol.model.ClusterBalanceResponse;
import io.camunda.gateway.protocol.model.ClusterCompletedRebalance;
import io.camunda.gateway.protocol.model.ClusterCompletedRebalancePartition;
import io.camunda.gateway.protocol.model.ClusterRebalancePartition;
import io.camunda.gateway.protocol.model.RebalanceCancellationResponse;
import io.camunda.service.ClusterRebalanceServices.ClusterBalanceState;
import io.camunda.service.ClusterRebalanceServices.ClusterRebalanceCancellation;
import io.camunda.service.ClusterRebalanceServices.ClusterRebalanceStatus;
import io.camunda.service.ClusterRebalanceServices.CompletedPartitionBalance;
import io.camunda.service.ClusterRebalanceServices.CompletedRebalance;
import io.camunda.service.ClusterRebalanceServices.PartitionBalance;
import io.camunda.service.ClusterRebalanceServices.PartitionBalanceState;
import io.camunda.service.ClusterRebalanceServices.PartitionOutcome;
import io.camunda.service.ClusterRebalanceServices.RebalanceResult;
import io.camunda.service.exception.ServiceException;
import io.camunda.service.exception.ServiceException.Status;
import java.time.Duration;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

/**
 * Maps between the v2 rebalance REST shapes and {@code service}'s REST-neutral {@link
 * io.camunda.service.ClusterRebalanceServices} types.
 *
 * <p>Kept beside {@link ClusterRebalanceController} rather than in {@code gateway-mapping-http}: it
 * answers for one narrow endpoint and does not fit that module's more general mapper conventions,
 * the same way {@link ClusterModeChangeMapper} and {@link RestoreRequestMapper} are kept local to
 * {@link ClusterRecoveryController}.
 */
@NullMarked
final class ClusterRebalanceMapper {

  private ClusterRebalanceMapper() {}

  /**
   * Reads an operator's request body, defaulting every setting it leaves out.
   *
   * @throws ServiceException {@code INVALID_ARGUMENT} if a duration is not ISO-8601, or a setting
   *     is out of range
   */
  static io.camunda.service.ClusterRebalanceServices.ClusterRebalanceRequest toServiceRequest(
      final io.camunda.gateway.protocol.model.@Nullable ClusterRebalanceRequest body) {
    if (body == null) {
      return io.camunda.service.ClusterRebalanceServices.ClusterRebalanceRequest
          .withConfiguredSettings();
    }
    return new io.camunda.service.ClusterRebalanceServices.ClusterRebalanceRequest(
        Boolean.TRUE.equals(body.getDryRun()),
        body.getReplicationLagThreshold(),
        duration("replicationTimeout", body.getReplicationTimeout()),
        body.getMaxTransferAttempts(),
        duration("leaderWaitTimeout", body.getLeaderWaitTimeout()));
  }

  private static @Nullable Duration duration(final String field, final @Nullable String value) {
    if (value == null) {
      return null;
    }
    final Duration parsed;
    try {
      parsed = Duration.parse(value);
    } catch (final DateTimeParseException e) {
      throw new ServiceException(
          "%s must be an ISO-8601 duration such as PT30S but was '%s'".formatted(field, value),
          Status.INVALID_ARGUMENT);
    }
    if (parsed.isNegative() || parsed.isZero()) {
      throw new ServiceException(
          "%s must be a positive ISO-8601 duration but was '%s'".formatted(field, value),
          Status.INVALID_ARGUMENT);
    }
    return parsed;
  }

  static ClusterBalanceResponse toClusterBalanceResponse(final ClusterRebalanceStatus status) {
    final var response =
        ClusterBalanceResponse.Builder.create()
            .state(toStateEnum(status.state()))
            .partitions(
                status.partitions().stream().map(ClusterRebalanceMapper::toPartition).toList());
    final var lastCompleted = status.lastCompletedRebalance();
    return response
        .lastCompletedRebalance(lastCompleted == null ? null : toCompletedRebalance(lastCompleted))
        .build();
  }

  static RebalanceCancellationResponse toRebalanceCancellationResponse(
      final ClusterRebalanceCancellation cancellation) {
    return RebalanceCancellationResponse.Builder.create()
        .wasRunning(cancellation.wasRunning())
        .build();
  }

  private static ClusterBalanceResponse.StateEnum toStateEnum(final ClusterBalanceState state) {
    return switch (state) {
      case BALANCED -> ClusterBalanceResponse.StateEnum.BALANCED;
      case BALANCING -> ClusterBalanceResponse.StateEnum.BALANCING;
      case UNBALANCED -> ClusterBalanceResponse.StateEnum.UNBALANCED;
    };
  }

  private static ClusterRebalancePartition toPartition(final PartitionBalance partition) {
    return ClusterRebalancePartition.Builder.create()
        .partitionId(partition.partitionId())
        .physicalTenantId(partition.physicalTenantId())
        .currentLeader(partition.currentLeader())
        .desiredLeader(partition.desiredLeader())
        .state(toPartitionStateEnum(partition.state()))
        .build();
  }

  private static ClusterRebalancePartition.StateEnum toPartitionStateEnum(
      final PartitionBalanceState state) {
    return switch (state) {
      case TRANSFERRING -> ClusterRebalancePartition.StateEnum.TRANSFERRING;
      case UNBALANCED -> ClusterRebalancePartition.StateEnum.UNBALANCED;
      case BALANCED -> ClusterRebalancePartition.StateEnum.BALANCED;
    };
  }

  private static ClusterCompletedRebalance toCompletedRebalance(
      final CompletedRebalance completed) {
    return ClusterCompletedRebalance.Builder.create()
        .startedAt(ResponseMapper.formatDate(completed.startedAt().atOffset(ZoneOffset.UTC)))
        .finishedAt(ResponseMapper.formatDate(completed.finishedAt().atOffset(ZoneOffset.UTC)))
        .result(toResultEnum(completed.result()))
        .partitions(
            completed.partitions().stream()
                .map(ClusterRebalanceMapper::toCompletedPartition)
                .toList())
        .build();
  }

  private static ClusterCompletedRebalance.ResultEnum toResultEnum(final RebalanceResult result) {
    return switch (result) {
      case COMPLETED -> ClusterCompletedRebalance.ResultEnum.COMPLETED;
      case CANCELLED -> ClusterCompletedRebalance.ResultEnum.CANCELLED;
      case FAILED -> ClusterCompletedRebalance.ResultEnum.FAILED;
    };
  }

  /**
   * A dry run never executes, so its plan's partitions carry no outcome - there is nothing to
   * report for those, only the plan.
   */
  private static ClusterCompletedRebalancePartition toCompletedPartition(
      final CompletedPartitionBalance partition) {
    final var outcome = partition.outcome();
    return ClusterCompletedRebalancePartition.Builder.create()
        .partitionId(partition.partitionId())
        .physicalTenantId(partition.physicalTenantId())
        .result(outcome == null ? null : toResultEnum(outcome))
        .build();
  }

  private static ClusterCompletedRebalancePartition.ResultEnum toResultEnum(
      final PartitionOutcome outcome) {
    return switch (outcome) {
      case TRANSFERRED -> ClusterCompletedRebalancePartition.ResultEnum.TRANSFERRED;
      case ALREADY_LEADER -> ClusterCompletedRebalancePartition.ResultEnum.ALREADY_LEADER;
      case NOT_MEMBER -> ClusterCompletedRebalancePartition.ResultEnum.NOT_MEMBER;
      case NOT_REPLICATING -> ClusterCompletedRebalancePartition.ResultEnum.NOT_REPLICATING;
      case UNREACHABLE -> ClusterCompletedRebalancePartition.ResultEnum.UNREACHABLE;
      case NOT_COORDINATOR -> ClusterCompletedRebalancePartition.ResultEnum.NOT_COORDINATOR;
      case STALE_CONFIGURATION -> ClusterCompletedRebalancePartition.ResultEnum.STALE_CONFIGURATION;
      case TRANSFER_IN_PROGRESS ->
          ClusterCompletedRebalancePartition.ResultEnum.TRANSFER_IN_PROGRESS;
      case LAG_TOO_HIGH -> ClusterCompletedRebalancePartition.ResultEnum.LAG_TOO_HIGH;
      case LEADER_INITIALIZING -> ClusterCompletedRebalancePartition.ResultEnum.LEADER_INITIALIZING;
      case CONFIGURATION_CHANGE_IN_PROGRESS ->
          ClusterCompletedRebalancePartition.ResultEnum.CONFIGURATION_CHANGE_IN_PROGRESS;
      case PAUSE_FAILED -> ClusterCompletedRebalancePartition.ResultEnum.PAUSE_FAILED;
      case REPLICATION_TIMED_OUT ->
          ClusterCompletedRebalancePartition.ResultEnum.REPLICATION_TIMED_OUT;
      case TIMEOUT_NOW_EXHAUSTED ->
          ClusterCompletedRebalancePartition.ResultEnum.TIMEOUT_NOW_EXHAUSTED;
      case LEADER_CHANGED -> ClusterCompletedRebalancePartition.ResultEnum.LEADER_CHANGED;
      case NO_LEADER -> ClusterCompletedRebalancePartition.ResultEnum.NO_LEADER;
      case NO_RESPONSE -> ClusterCompletedRebalancePartition.ResultEnum.NO_RESPONSE;
      case CANCELLED -> ClusterCompletedRebalancePartition.ResultEnum.CANCELLED;
    };
  }
}
