/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.rebalance;

import io.atomix.cluster.MemberId;
import org.jspecify.annotations.NullMarked;
import org.jspecify.annotations.Nullable;

/**
 * One partition's current leadership balance, independent of any rebalance's fixed plan.
 *
 * @param physicalTenantId the partition group this partition belongs to; partition ids are unique
 *     only within a group
 * @param partitionId the partition id
 * @param currentLeader the leader the topology currently shows, or {@code null} if it has none
 * @param desiredLeader the member the configuration wants to lead this partition
 * @param state whether this partition is being actively transferred, unbalanced, or balanced
 */
@NullMarked
public record LivePartitionBalance(
    String physicalTenantId,
    int partitionId,
    @Nullable MemberId currentLeader,
    MemberId desiredLeader,
    State state) {

  /** Where a single partition stands, live, independent of any rebalance's fixed plan. */
  public enum State {
    /** A rebalance is actively transferring this partition's leadership. */
    TRANSFERRING,
    /** The current leader differs from the desired leader, or there is no current leader. */
    UNBALANCED,
    /** The current leader is the desired leader. */
    BALANCED
  }
}
