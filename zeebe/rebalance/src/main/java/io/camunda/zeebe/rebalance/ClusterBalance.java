/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.rebalance;

import java.util.List;
import org.jspecify.annotations.NullMarked;

/**
 * The cluster's current leadership balance, derived from the current cluster configuration and live
 * topology - not from whether a rebalance happens to be running.
 *
 * @param state the aggregate balance
 * @param partitions every partition covered by the current configuration, with its live state
 */
@NullMarked
public record ClusterBalance(State state, List<LivePartitionBalance> partitions) {

  /** The cluster's aggregate leadership balance. */
  public enum State {
    /** A rebalance is actively transferring one partition's leadership. */
    BALANCING,
    /**
     * No partition is being actively transferred, but at least one is not led by its desired
     * leader.
     */
    UNBALANCED,
    /** Every partition is led by its desired leader. */
    BALANCED
  }

  /** Derives the aggregate state from the partitions' own live states. */
  public static ClusterBalance of(final List<LivePartitionBalance> partitions) {
    var state = State.BALANCED;
    for (final var partition : partitions) {
      state =
          switch (partition.state()) {
            case TRANSFERRING -> State.BALANCING;
            case UNBALANCED -> state == State.BALANCING ? state : State.UNBALANCED;
            case BALANCED -> state;
          };
    }
    return new ClusterBalance(state, partitions);
  }
}
