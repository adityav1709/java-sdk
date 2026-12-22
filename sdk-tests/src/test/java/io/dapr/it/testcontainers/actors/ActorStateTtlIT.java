/*
 * Copyright 2026 The Dapr Authors
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *     http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.dapr.it.testcontainers.actors;

import io.dapr.actors.ActorId;
import io.dapr.actors.client.ActorClient;
import io.dapr.actors.client.ActorProxy;
import io.dapr.actors.client.ActorProxyBuilder;
import io.dapr.it.testcontainers.actors.services.springboot.StatefulActor;
import io.dapr.it.testcontainers.actors.services.springboot.StatefulActorService;
import io.dapr.it.testcontainers.support.DaprTestEnvironment;
import io.dapr.testcontainers.Component;
import io.dapr.testcontainers.Configuration;
import io.dapr.testcontainers.Feature;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import static io.dapr.it.Retry.callWithRetry;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Actor state TTL against a MySQL state store, with the ActorStateTTL preview feature enabled.
 * Redis does not return the ttlExpireTime of a state key, so the other actor tests stay on Redis
 * and only this test uses MySQL.
 */
@Tag("testcontainers")
public class ActorStateTtlIT {

  private static final Logger logger = LoggerFactory.getLogger(ActorStateTtlIT.class);

  private static final String ACTOR_TYPE = "StatefulActorTest";

  private static final Duration SHORT_TTL = Duration.ofSeconds(StatefulActor.SHORT_TTL_SECONDS);

  private static final Duration LONG_TTL = Duration.ofSeconds(StatefulActor.LONG_TTL_SECONDS);

  // The state store counts whole seconds, so a key can outlive its TTL by up to a second.
  private static final Duration EXPIRY_MARGIN = Duration.ofSeconds(2);

  // No database name in the connection string: the store appends its own schema name to it.
  private static final DaprTestEnvironment ENVIRONMENT = DaprTestEnvironment.forHttpActors(
      "actor-state-ttl-it", StatefulActorService.class, ACTOR_TYPE)
      .withPrerequisite(
          new GenericContainer<>("mysql:8")
              .withEnv("MYSQL_ROOT_PASSWORD", "dapr")
              .withExposedPorts(3306)
              // The image starts a temporary server on port 0 first; wait for the real one.
              .waitingFor(Wait.forLogMessage(".*ready for connections.*port: 3306.*\\n", 1)
                  .withStartupTimeout(Duration.ofMinutes(2))),
          "mysql",
          List.of(new Component("statestore", "state.mysql", "v1", Map.of(
              "connectionString", "root:dapr@tcp(mysql:3306)/",
              "actorStateStore", "true"))))
      .withConfiguration(new Configuration("actor-state-ttl",
          null, null, null, null, null, null, null, null, null,
          List.of(new Feature("ActorStateTTL", true))));

  private static ActorClient actorClient;

  @BeforeAll
  public static void start() throws Exception {
    ENVIRONMENT.start();
    actorClient = ENVIRONMENT.actorClient();
  }

  @AfterAll
  public static void stop() {
    try {
      if (actorClient != null) {
        actorClient.close();
      }
    } finally {
      ENVIRONMENT.stop();
    }
  }

  /**
   * The expiration is computed by the SDK when the state is set: the cached value stops being
   * served once the TTL elapses, and the state store has expired the key by then too.
   */
  @Test
  public void stateExpiresFromCacheAndStore() throws Exception {
    ActorId actorId = new ActorId(UUID.randomUUID().toString());
    ActorProxy proxy = newProxy(actorId);

    callWithRetry(() -> {
      logger.debug("Invoking readMessage where data is not present yet ... ");
      assertNull(proxy.invokeMethod("readMessage", String.class).block());
    }, 10000);

    Instant written = Instant.now();
    proxy.invokeMethod("writeMessageWithShortTtl", "expires soon").block();

    logger.debug("Invoking readMessage where data is still cached ... ");
    assertEquals("expires soon", proxy.invokeMethod("readMessage", String.class).block());
    assertTrue(Instant.now().isBefore(written.plus(SHORT_TTL)), "TTL elapsed before the cached read");

    waitUntil(written.plus(SHORT_TTL).plus(EXPIRY_MARGIN));

    logger.debug("Invoking readMessage after the TTL elapsed ... ");
    assertNull(proxy.invokeMethod("readMessage", String.class).block());

    // A new JVM has no actor state cache, so this read is answered by MySQL alone.
    ActorProxy newProxy = restartAppAndNewProxy(actorId);

    callWithRetry(() -> {
      logger.debug("Invoking readMessage where data expired in the store ... ");
      assertNull(newProxy.invokeMethod("readMessage", String.class).block());
    }, 5000);
  }

  /**
   * The expiration is read back from the state store (ttlExpireTime): a value loaded from MySQL
   * while its TTL is still running stops being served from the cache once that TTL elapses.
   */
  @Test
  public void expirationLoadedFromStoreExpiresTheCache() throws Exception {
    ActorId actorId = new ActorId(UUID.randomUUID().toString());
    ActorProxy proxy = newProxy(actorId);

    Instant beforeWrite = Instant.now();
    callWithRetry(() -> {
      logger.debug("Invoking writeMessageWithLongTtl ... ");
      proxy.invokeMethod("writeMessageWithLongTtl", "expires later").block();
    }, 10000);
    Instant written = Instant.now();

    // A new JVM has no actor state cache: the value and its expiration now come from MySQL.
    ActorProxy newProxy = restartAppAndNewProxy(actorId);

    callWithRetry(() -> {
      logger.debug("Invoking readMessage where the live key is loaded from the store ... ");
      assertEquals("expires later", newProxy.invokeMethod("readMessage", String.class).block());
    }, 5000);
    assertTrue(Instant.now().isBefore(beforeWrite.plus(LONG_TTL)),
        "TTL elapsed before the key was read from the store, raise LONG_TTL_SECONDS");

    waitUntil(written.plus(LONG_TTL).plus(EXPIRY_MARGIN));

    // The actor is still active and never set this state itself. Its cache can only know
    // the value expired from the ttlExpireTime the state store returned.
    logger.debug("Invoking readMessage after the TTL loaded from the store elapsed ... ");
    assertNull(newProxy.invokeMethod("readMessage", String.class).block());
  }

  private static ActorProxy newProxy(ActorId actorId) {
    return new ActorProxyBuilder<>(ACTOR_TYPE, ActorProxy.class, actorClient).build(actorId);
  }

  private static ActorProxy restartAppAndNewProxy(ActorId actorId) {
    logger.debug("Restarting app ...");
    actorClient.close();
    actorClient = null;
    ENVIRONMENT.restartApp();
    actorClient = ENVIRONMENT.actorClient();
    return newProxy(actorId);
  }

  private static void waitUntil(Instant instant) throws InterruptedException {
    long millis = Duration.between(Instant.now(), instant).toMillis();
    if (millis > 0) {
      Thread.sleep(millis);
    }
  }
}
