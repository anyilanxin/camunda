/*
 * Copyright Camunda Services GmbH and/or licensed to Camunda Services GmbH under
 * one or more contributor license agreements. See the NOTICE file distributed
 * with this work for additional information regarding copyright ownership.
 * Licensed under the Camunda License 1.0. You may not use this file
 * except in compliance with the Camunda License 1.0.
 */
package io.camunda.it.auth;

import static org.assertj.core.api.Assertions.assertThat;

import io.camunda.client.CamundaClient;
import io.camunda.qa.util.auth.TestUser;
import io.camunda.qa.util.auth.UserDefinition;
import io.camunda.qa.util.multidb.MultiDbTest;
import io.camunda.qa.util.multidb.MultiDbTestApplication;
import io.camunda.zeebe.qa.util.cluster.TestStandaloneBroker;
import java.net.HttpURLConnection;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Base64;
import java.util.List;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledIfSystemProperty;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Full-stack integration tests proving {@code /cluster/v2/rebalance} sits behind the same
 * cluster-admin Basic-auth chain as {@link ClusterAdminBasicAuthenticationIT} already proves for
 * {@code /cluster/v2/topology}. No new security filter or method-level authorization is introduced
 * for this endpoint - the existing {@code /cluster/v2/**} chain is the mechanism under test.
 */
@MultiDbTest
@DisabledIfSystemProperty(named = "test.integration.camunda.database.type", matches = "AWS_OS")
public class ClusterRebalanceAuthenticationIT {

  private static final String PATH_CLUSTER_REBALANCE = "cluster/v2/rebalance";

  private static final String CLUSTER_ADMIN_USER = "cluster-operator";
  private static final String CLUSTER_ADMIN_PASSWORD = "cluster-secret";

  private static final String DB_USERNAME = "db_user";
  private static final String DB_PASSWORD = "db_password";

  @MultiDbTestApplication
  private static final TestStandaloneBroker BROKER =
      new TestStandaloneBroker()
          .withBasicAuth()
          .withAuthenticatedAccess()
          .withProperty("camunda.security.cluster-admin.basic.users[0].name", CLUSTER_ADMIN_USER)
          .withProperty(
              "camunda.security.cluster-admin.basic.users[0].password", CLUSTER_ADMIN_PASSWORD);

  // A real, secondary-storage-backed user - used to prove it cannot reach the cluster-admin chain.
  @UserDefinition
  private static final TestUser DB_USER = new TestUser(DB_USERNAME, DB_PASSWORD, List.of());

  private static CamundaClient camundaClient;
  @AutoClose private final HttpClient httpClient = HttpClient.newHttpClient();

  @ParameterizedTest
  @ValueSource(strings = {"GET", "POST", "DELETE"})
  void shouldAllowClusterAdminCredentialsToReachRebalance(final String method) throws Exception {
    // when
    final HttpResponse<String> response =
        send(
            method,
            clusterUri(PATH_CLUSTER_REBALANCE),
            basicAuth(CLUSTER_ADMIN_USER, CLUSTER_ADMIN_PASSWORD));

    // then - authenticated and past the security chain; never 401
    assertThat(response.statusCode()).isNotEqualTo(HttpURLConnection.HTTP_UNAUTHORIZED);
  }

  @ParameterizedTest
  @ValueSource(strings = {"GET", "POST", "DELETE"})
  void shouldRejectRebalanceWithoutCredentials(final String method) throws Exception {
    // when
    final HttpResponse<String> response = send(method, clusterUri(PATH_CLUSTER_REBALANCE), null);

    // then
    assertThat(response.statusCode()).isEqualTo(HttpURLConnection.HTTP_UNAUTHORIZED);
  }

  @Test
  void shouldRejectRebalanceWithWrongClusterAdminCredentials() throws Exception {
    // when
    final HttpResponse<String> response =
        send(
            "GET",
            clusterUri(PATH_CLUSTER_REBALANCE),
            basicAuth(CLUSTER_ADMIN_USER, "wrong-password"));

    // then
    assertThat(response.statusCode()).isEqualTo(HttpURLConnection.HTTP_UNAUTHORIZED);
  }

  @Test
  void shouldRejectRebalanceWithARealDbBackedUser() throws Exception {
    // when - a real, secondary-storage-backed user presents valid DB credentials to the cluster API
    final HttpResponse<String> response =
        send("GET", clusterUri(PATH_CLUSTER_REBALANCE), basicAuth(DB_USERNAME, DB_PASSWORD));

    // then - the cluster-admin chain has its own isolated store; a DB user is not known to it
    assertThat(response.statusCode()).isEqualTo(HttpURLConnection.HTTP_UNAUTHORIZED);
  }

  private HttpResponse<String> send(
      final String method, final URI uri, final String authorizationHeader) throws Exception {
    final HttpRequest.Builder builder =
        HttpRequest.newBuilder(uri)
            .method(
                method,
                "POST".equals(method)
                    ? HttpRequest.BodyPublishers.noBody()
                    : HttpRequest.BodyPublishers.noBody());
    if (authorizationHeader != null) {
      builder.header("Authorization", authorizationHeader);
    }
    return httpClient.send(builder.build(), HttpResponse.BodyHandlers.ofString());
  }

  private static String basicAuth(final String user, final String password) {
    return "Basic " + Base64.getEncoder().encodeToString((user + ":" + password).getBytes());
  }

  // The cluster-admin API is cluster-wide, so it is always addressed at the gateway root - never
  // under a /physical-tenants/<id> prefix. In physical-tenant mode the client's REST address
  // carries that prefix, so strip it to reach the root.
  private static URI clusterUri(final String path) {
    final String base =
        camundaClient
            .getConfiguration()
            .getRestAddress()
            .toString()
            .replaceAll("/+$", "")
            .replaceFirst("/physical-tenants/[^/]+$", "");
    return URI.create(base + "/" + path);
  }
}
