/*
 * Copyright 2021 The Dapr Authors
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

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Empty;
import io.dapr.config.Properties;
import io.dapr.exceptions.DaprException;
import io.dapr.v1.DaprActorsProtos;
import io.dapr.v1.DaprGrpc;
import io.dapr.v1.DaprMetadataProtos;
import io.grpc.ManagedChannel;
import io.grpc.stub.StreamObserver;
import reactor.core.publisher.Mono;
import reactor.core.publisher.MonoSink;

import java.io.IOException;
import java.nio.charset.Charset;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;

import static io.dapr.utils.FailurePolicyUtils.getJobFailurePolicy;

/**
 * A DaprClient over HTTP for Actor's runtime.
 */
class DaprClientImpl implements DaprClient {

  /**
   * Use to handle internal serialization.
   */
  private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

  /**
   * Dapr's charset.
   */
  private static final Charset CHARSET = Properties.STRING_CHARSET.get();

  /**
   * The GRPC client to be used.
   *
   * @see io.dapr.v1.DaprGrpc.DaprStub
   */
  private DaprGrpc.DaprStub client;

  /**
   * Internal constructor.
   *
   * @param channel channel (client needs to close channel after use).
   */
  DaprClientImpl(ManagedChannel channel) {
    this(DaprGrpc.newStub(channel));
  }

  /**
   * Internal constructor.
   *
   * @param daprStubClient Dapr's GRPC client.
   */
  DaprClientImpl(DaprGrpc.DaprStub daprStubClient) {
    this.client = daprStubClient;
  }

  /**
   * {@inheritDoc}
   */
  @Override
  public Mono<ActorState<byte[]>> getState(String actorType, String actorId, final String keyName) {
    DaprActorsProtos.GetActorStateRequest req =
        DaprActorsProtos.GetActorStateRequest.newBuilder()
                    .setActorType(actorType)
                    .setActorId(actorId)
                    .setKey(keyName)
                    .build();

    return Mono.<DaprActorsProtos.GetActorStateResponse>create(it ->
            client.getActorState(req, createStreamObserver(it))).map(r -> {
              Instant expiration = parseExpiration(r.getMetadataOrDefault("ttlExpireTime", null));
              return new ActorState<>(keyName, r.getData().toByteArray(), expiration);
            });
  }

  /**
   * {@inheritDoc}
   */
  @Override
  public Mono<Void> saveStateTransactionally(
      String actorType,
      String actorId,
      List<ActorStateOperation> operations) {
    List<DaprActorsProtos.TransactionalActorStateOperation> grpcOps = new ArrayList<>();
    for (ActorStateOperation op : operations) {
      String operationType = op.getOperationType();
      String key = op.getState().getName();
      Object value = op.getState().getValue();
      Instant expiration = op.getState().getExpiration();
      Long ttlInSeconds = null;
      if (expiration != null) {
        // Round up: the store counts whole seconds and must not expire the key before the cache does.
        long ttlInMillis = Duration.between(Instant.now(), expiration).toMillis();
        // ActorStateManager deletes a state that already expired; 1s covers one expiring right now.
        ttlInSeconds = Math.max(1L, (ttlInMillis + 999) / 1000);
      }
      DaprActorsProtos.TransactionalActorStateOperation.Builder opBuilder =
          DaprActorsProtos.TransactionalActorStateOperation.newBuilder()
              .setOperationType(operationType)
              .setKey(key);

      if (ttlInSeconds != null) {
        opBuilder.putMetadata("ttlInSeconds", ttlInSeconds.toString());
      }

      if (value != null) {
        if (value instanceof String) {
          opBuilder.setValue(Any.newBuilder().setValue(ByteString.copyFrom((String) value, CHARSET)));
        } else if (value instanceof byte[]) {
          try {
            String base64 = OBJECT_MAPPER.writeValueAsString(value);
            opBuilder.setValue(Any.newBuilder().setValue(ByteString.copyFrom(base64, CHARSET)));
          } catch (IOException e) {
            return Mono.error(e);
          }
        } else {
          return Mono.error(() -> {
            throw new IllegalArgumentException("Actor state value must be String or byte[]");
          });
        }
      }

      grpcOps.add(opBuilder.build());
    }

    DaprActorsProtos.ExecuteActorStateTransactionRequest req =
        DaprActorsProtos.ExecuteActorStateTransactionRequest.newBuilder()
            .setActorType(actorType)
            .setActorId(actorId)
            .addAllOperations(grpcOps)
            .build();

    return Mono.<Empty>create(it -> client.executeActorStateTransaction(req, createStreamObserver(it))).then();
  }

  /**
   * {@inheritDoc}
   */
  @Override
  public Mono<Void> registerReminder(
      String actorType,
      String actorId,
      String reminderName,
      ActorReminderParams reminderParams) {

    var builder =
        DaprActorsProtos.RegisterActorReminderRequest.newBuilder()
                    .setActorType(actorType)
                    .setActorId(actorId)
                    .setName(reminderName)
                    .setData(ByteString.copyFrom(reminderParams.getData()))
                    .setDueTime(ActorScheduleUtils.formatDueTime(reminderParams.getDueTime()))
                    .setPeriod(ActorScheduleUtils.formatPeriod(
                        reminderParams.getPeriod(), reminderParams.getRepetitions()))
                    .setTtl(ActorScheduleUtils.formatDuration(reminderParams.getTtl()));

    if (reminderParams.getFailurePolicy() != null) {
      builder.setFailurePolicy(getJobFailurePolicy(reminderParams.getFailurePolicy()));
    }

    DaprActorsProtos.RegisterActorReminderRequest req = builder.build();
    return Mono.<Empty>create(it -> client.registerActorReminder(req, createStreamObserver(it))).then().then();
  }

  /**
   * {@inheritDoc}
   */
  @Override
  public Mono<Void> unregisterReminder(String actorType, String actorId, String reminderName) {
    DaprActorsProtos.UnregisterActorReminderRequest req =
        DaprActorsProtos.UnregisterActorReminderRequest.newBuilder()
            .setActorType(actorType)
            .setActorId(actorId)
            .setName(reminderName)
            .build();

    return Mono.<Empty>create(it -> client.unregisterActorReminder(req, createStreamObserver(it))).then().then();
  }

  /**
   * {@inheritDoc}
   */
  @Override
  public Mono<Void> registerTimer(
      String actorType,
      String actorId,
      String timerName,
      ActorTimerParams timerParams) {
    DaprActorsProtos.RegisterActorTimerRequest req =
        DaprActorsProtos.RegisterActorTimerRequest.newBuilder()
             .setActorType(actorType)
             .setActorId(actorId)
             .setName(timerName)
             .setCallback(timerParams.getCallback())
             .setData(ByteString.copyFrom(timerParams.getData()))
             .setDueTime(ActorScheduleUtils.formatDueTime(timerParams.getDueTime()))
             .setPeriod(ActorScheduleUtils.formatPeriod(timerParams.getPeriod(), timerParams.getRepetitions()))
             .setTtl(ActorScheduleUtils.formatDuration(timerParams.getTtl()))
             .build();

    return Mono.<Empty>create(it -> client.registerActorTimer(req, createStreamObserver(it))).then().then();
  }

  /**
   * {@inheritDoc}
   */
  @Override
  public Mono<Void> unregisterTimer(String actorType, String actorId, String timerName) {
    DaprActorsProtos.UnregisterActorTimerRequest req =
        DaprActorsProtos.UnregisterActorTimerRequest.newBuilder()
            .setActorType(actorType)
            .setActorId(actorId)
            .setName(timerName)
            .build();

    return Mono.<Empty>create(it -> client.unregisterActorTimer(req, createStreamObserver(it))).then().then();
  }

  /**
   * Parses the expiration a state store returned for a key (ttlExpireTime, RFC 3339).
   *
   * @param ttlExpireTime Expiration as returned by the state store, possibly null or empty.
   * @return Expiration, or null when there is none or it cannot be read. The value is then
   *         served until the state store expires it, as with a store that returns no expiration.
   */
  private static Instant parseExpiration(String ttlExpireTime) {
    if ((ttlExpireTime == null) || ttlExpireTime.isEmpty()) {
      return null;
    }

    try {
      return Instant.parse(ttlExpireTime);
    } catch (DateTimeParseException e) {
      return null;
    }
  }

  /**
   * {@inheritDoc}
   */
  @Override
  public Mono<String> getRuntimeVersion() {
    DaprMetadataProtos.GetMetadataRequest req = DaprMetadataProtos.GetMetadataRequest.newBuilder().build();
    return Mono.<DaprMetadataProtos.GetMetadataResponse>create(it -> client.getMetadata(req, createStreamObserver(it)))
        .map(DaprMetadataProtos.GetMetadataResponse::getRuntimeVersion);
  }

  private <T> StreamObserver<T> createStreamObserver(MonoSink<T> sink) {
    return new StreamObserver<T>() {
      @Override
      public void onNext(T value) {
        sink.success(value);
      }

      @Override
      public void onError(Throwable t) {
        sink.error(DaprException.propagate(new ExecutionException(t)));
      }

      @Override
      public void onCompleted() {
        sink.success();
      }
    };
  }

}
