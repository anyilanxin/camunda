/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.zeebe.engine.state.immutable;

public interface MigrationState {

  boolean shouldRunElementInstancePopulateProcessInstanceByDefinitionKey();

  /**
   * @return a string representing the version that applied migrations or null if the version is
   *     (not yet) set.
   */
  String getMigratedByVersion();

  /**
   * @return true if a migration ever ran despite being flagged incompatible with the previously
   *     recorded version (e.g. a skipped minor version or a downgrade), because version-check
   *     restriction was disabled at the time. Never resets to false once set, so callers must never
   *     treat {@link #getMigratedByVersion()} alone as proof this replica's history is free of a
   *     forced, risky transition.
   */
  boolean isIncompatibleMigrationForced();
}
