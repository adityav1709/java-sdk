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
limitations under the License.
*/

package io.dapr.actors.runtime;

import io.dapr.actors.ActorId;
import io.dapr.serializer.DefaultObjectSerializer;
import io.dapr.utils.TypeRef;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ActorStateManagerTtlTest {

  private static final String KEY = "message";

  private static final Duration SHORT_TTL = Duration.ofMillis(50);

  private static final Duration LONG_TTL = Duration.ofHours(1);

  private final RecordingStateProvider provider = new RecordingStateProvider();

  private final ActorStateManager manager = new ActorStateManager(provider, "MyActor", new ActorId("1"));

  @Test
  public void addWithTtlSavesTheExpiration() {
    Instant before = Instant.now();
    manager.add(KEY, "value", LONG_TTL).block();
    manager.save().block();

    assertEquals(1, provider.applied.size());
    ActorStateChange change = provider.applied.get(0);
    assertEquals(ActorStateChangeKind.ADD, change.getChangeKind());
    assertEquals("value", change.getState().getValue());
    Instant expiration = change.getState().getExpiration();
    assertNotNull(expiration);
    assertFalse(expiration.isBefore(before.plus(LONG_TTL)));
    assertFalse(expiration.isAfter(Instant.now().plus(LONG_TTL)));
  }

  @Test
  public void addWithoutTtlOrWithNonPositiveTtlHasNoExpiration() {
    manager.add("none", "value").block();
    manager.add("null", "value", null).block();
    manager.add("zero", "value", Duration.ZERO).block();
    manager.add("negative", "value", Duration.ofSeconds(-1)).block();
    manager.save().block();

    assertEquals(4, provider.applied.size());
    for (ActorStateChange change : provider.applied) {
      assertNull(change.getState().getExpiration(), change.getState().getName());
    }
  }

  @Test
  public void addIsDuplicateWhileTheStateIsLive() {
    manager.add(KEY, "value", LONG_TTL).block();

    assertThrows(IllegalStateException.class, () -> manager.add(KEY, "other", LONG_TTL).block());
  }

  @Test
  public void addSucceedsOnceTheCachedStateExpired() throws Exception {
    manager.add(KEY, "value", SHORT_TTL).block();
    manager.save().block();
    assertTrue(manager.contains(KEY).block());

    waitForExpiration();

    // contains() and add() must agree that the state is gone.
    assertFalse(manager.contains(KEY).block());
    assertThrows(NoSuchElementException.class, () -> manager.get(KEY, String.class).block());
    manager.add(KEY, "fresh", LONG_TTL).block();

    assertTrue(manager.contains(KEY).block());
    assertEquals("fresh", manager.get(KEY, String.class).block());

    provider.applied.clear();
    manager.save().block();
    assertEquals(1, provider.applied.size());
    assertEquals(ActorStateChangeKind.UPDATE, provider.applied.get(0).getChangeKind());
    assertEquals("fresh", provider.applied.get(0).getState().getValue());
    assertNotNull(provider.applied.get(0).getState().getExpiration());
  }

  @Test
  public void stateExpiredBeforeSaveIsDeletedNotSaved() throws Exception {
    manager.set(KEY, "kept forever").block();
    manager.save().block();
    provider.applied.clear();

    manager.set(KEY, "expires before save", SHORT_TTL).block();
    waitForExpiration();
    manager.save().block();

    // Saving the expired value would keep it alive; skipping it would bring "kept forever" back.
    assertEquals(1, provider.applied.size());
    assertEquals(ActorStateChangeKind.REMOVE, provider.applied.get(0).getChangeKind());
    assertEquals(KEY, provider.applied.get(0).getState().getName());
    assertNull(provider.applied.get(0).getState().getValue());
    assertFalse(provider.store.containsKey(KEY));
    assertFalse(manager.contains(KEY).block());
  }

  @Test
  public void expiredStateIsEvictedFromTheCacheOnSave() throws Exception {
    manager.set(KEY, "value", SHORT_TTL).block();
    manager.save().block();
    waitForExpiration();
    manager.save().block();

    // The cache no longer answers for the key: the state store is asked again.
    provider.store.put(KEY, new ActorState<>(KEY, "written by the store"));
    assertTrue(manager.contains(KEY).block());
    assertEquals("written by the store", manager.get(KEY, String.class).block());
  }

  @Test
  public void expirationReturnedByTheStateStoreIsHonored() throws Exception {
    provider.store.put(KEY, new ActorState<>(KEY, "value", Instant.now().plus(SHORT_TTL)));

    assertEquals("value", manager.get(KEY, String.class).block());
    assertTrue(manager.contains(KEY).block());

    waitForExpiration();

    assertFalse(manager.contains(KEY).block());
    assertThrows(NoSuchElementException.class, () -> manager.get(KEY, String.class).block());
  }

  private static void waitForExpiration() throws InterruptedException {
    Thread.sleep(SHORT_TTL.toMillis() * 3);
  }

  /**
   * State provider that keeps what was saved and records every change it was asked to apply.
   * It never expires anything by itself, so expiry seen in a test comes from ActorStateManager.
   */
  private static final class RecordingStateProvider extends DaprStateAsyncProvider {

    private final Map<String, ActorState<Object>> store = new HashMap<>();

    private final List<ActorStateChange> applied = new ArrayList<>();

    private RecordingStateProvider() {
      super(null, new DefaultObjectSerializer());
    }

    @Override
    @SuppressWarnings("unchecked")
    <T> Mono<ActorState<T>> load(String actorType, ActorId actorId, String stateName, TypeRef<T> type) {
      return Mono.defer(() -> {
        ActorState<Object> state = store.get(stateName);
        if (state == null) {
          return Mono.empty();
        }
        return Mono.just(new ActorState<>(stateName, (T) state.getValue(), state.getExpiration()));
      });
    }

    @Override
    Mono<Boolean> contains(String actorType, ActorId actorId, String stateName) {
      return Mono.fromSupplier(() -> store.containsKey(stateName));
    }

    @Override
    Mono<Void> apply(String actorType, ActorId actorId, ActorStateChange... stateChanges) {
      return Mono.fromRunnable(() -> {
        for (ActorStateChange change : stateChanges) {
          applied.add(change);
          String name = change.getState().getName();
          if (change.getChangeKind() == ActorStateChangeKind.REMOVE) {
            store.remove(name);
          } else {
            store.put(name, new ActorState<>(name, change.getState().getValue(), change.getState().getExpiration()));
          }
        }
      });
    }
  }
}
