/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.rebalance;

import io.camunda.zeebe.dynamic.config.state.CurrentClusterConfiguration;
import io.camunda.zeebe.dynamic.config.state.PartitionGroupConfiguration;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

/**
 * Decides which member should lead each partition of a cluster configuration, and which member
 * currently does.
 *
 * <p>Shared between {@link SequentialRebalanceRunner}, which fixes a plan once for the partitions a
 * rebalance will transfer, and the live cluster balance a {@code GET} answers with even while no
 * rebalance is running - both need the same desired-leader selection over the same {@link
 * PartitionLeaders} source, so this is the one place it is decided.
 */
@NullMarked
public final class PartitionBalancePlanner {

  private final PartitionLeaders partitionLeaders;

  public PartitionBalancePlanner(final PartitionLeaders partitionLeaders) {
    this.partitionLeaders = partitionLeaders;
  }

  /**
   * Decides what a rebalance would do to each partition of {@code configuration}: every partition
   * of every physical tenant's partition group, with the desired leader the configuration names and
   * the leader the topology currently shows.
   */
  public List<PartitionRebalance> plan(final CurrentClusterConfiguration configuration) {
    return configuration.partitionGroups().entrySet().stream()
        .sorted(Map.Entry.comparingByKey())
        .flatMap(entry -> planGroup(entry.getKey(), entry.getValue()))
        .toList();
  }

  private Stream<PartitionRebalance> planGroup(
      final String physicalTenantId, final PartitionGroupConfiguration group) {
    final var groupLeaders = partitionLeaders.forGroup(physicalTenantId);
    return group
        .partitionIds()
        .mapToObj(partitionId -> planPartition(physicalTenantId, group, groupLeaders, partitionId));
  }

  /**
   * The cluster's current leadership balance: every partition {@link #plan} would cover, each
   * marked {@link LivePartitionBalance.State#TRANSFERRING} if it matches {@code transferring} - the
   * partition a running rebalance currently has in flight, if any - and otherwise {@code BALANCED}
   * or {@code UNBALANCED} from the live topology, regardless of what any rebalance's fixed plan
   * once decided about it.
   */
  public ClusterBalance liveBalance(
      final CurrentClusterConfiguration configuration,
      final @Nullable PartitionRebalance transferring) {
    final var partitions =
        plan(configuration).stream().map(partition -> toLive(partition, transferring)).toList();
    return ClusterBalance.of(partitions);
  }

  private LivePartitionBalance toLive(
      final PartitionRebalance partition, final @Nullable PartitionRebalance transferring) {
    final var state =
        isTransferring(partition, transferring)
            ? LivePartitionBalance.State.TRANSFERRING
            : partition.isBalanced()
                ? LivePartitionBalance.State.BALANCED
                : LivePartitionBalance.State.UNBALANCED;
    return new LivePartitionBalance(
        partition.physicalTenantId(),
        partition.partitionId(),
        partition.currentLeader(),
        partition.desiredLeader(),
        state);
  }

  private boolean isTransferring(
      final PartitionRebalance partition, final @Nullable PartitionRebalance transferring) {
    return transferring != null
        && transferring.physicalTenantId().equals(partition.physicalTenantId())
        && transferring.partitionId() == partition.partitionId();
  }

  private PartitionRebalance planPartition(
      final String physicalTenantId,
      final PartitionGroupConfiguration group,
      final PartitionLeaders.PartitionGroupLeaders groupLeaders,
      final int partitionId) {
    final var desiredLeader =
        group
            .getDesiredLeader(partitionId)
            .orElseThrow(
                () ->
                    new IllegalStateException(
                        "No member of physical tenant %s's partition group is eligible to lead "
                            + "partition %d, so it cannot be planned"
                                .formatted(physicalTenantId, partitionId)));
    final var currentLeader = groupLeaders.currentLeader(partitionId);
    if (currentLeader.map(desiredLeader::equals).orElse(false)) {
      return PartitionRebalance.alreadyLeader(physicalTenantId, partitionId, desiredLeader);
    }
    return PartitionRebalance.pending(
        physicalTenantId, partitionId, currentLeader.orElse(null), desiredLeader);
  }
}
