// Copyright (c) 2020-2026 Broadcom. All Rights Reserved.
// The term "Broadcom" refers to Broadcom Inc. and/or its subsidiaries.
//
// This software, the RabbitMQ Stream Java client library, is dual-licensed under the
// Mozilla Public License 2.0 ("MPL"), and the Apache License version 2 ("ASL").
// For the MPL, please see LICENSE-MPL-RabbitMQ. For the ASL,
// please see LICENSE-APACHE2.
//
// This software is distributed on an "AS IS" basis, WITHOUT WARRANTY OF ANY KIND,
// either express or implied. See the LICENSE file for specific language governing
// rights and limitations of this software.
//
// If you have any questions regarding licensing, please contact us at
// info@rabbitmq.com.
package com.rabbitmq.stream.impl;

import static com.rabbitmq.stream.BackOffDelayPolicy.fixedWithInitialDelay;
import static com.rabbitmq.stream.impl.ConsumersCoordinator.MAX_SUBSCRIPTIONS_PER_CLIENT;
import static com.rabbitmq.stream.impl.ConsumersCoordinator.deprioritizeSuspects;
import static com.rabbitmq.stream.impl.ConsumersCoordinator.pickBroker;
import static com.rabbitmq.stream.impl.ConsumersCoordinator.recoverable;
import static com.rabbitmq.stream.impl.CoordinatorUtils.pickSlot;
import static com.rabbitmq.stream.impl.CoordinatorUtils.watchdogShouldReDispatch;
import static com.rabbitmq.stream.impl.TestUtils.b;
import static com.rabbitmq.stream.impl.TestUtils.latchAssert;
import static com.rabbitmq.stream.impl.TestUtils.metadata;
import static com.rabbitmq.stream.impl.TestUtils.namedConsumer;
import static com.rabbitmq.stream.impl.TestUtils.waitAtMost;
import static com.rabbitmq.stream.impl.Utils.brokerPicker;
import static java.lang.String.format;
import static java.util.Collections.emptyList;
import static java.util.Collections.singletonList;
import static java.util.stream.Collectors.toList;
import static java.util.stream.IntStream.range;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyByte;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.after;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.timeout;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.rabbitmq.stream.Address;
import com.rabbitmq.stream.BackOffDelayPolicy;
import com.rabbitmq.stream.ByteCapacity;
import com.rabbitmq.stream.Constants;
import com.rabbitmq.stream.ConsumerFlowStrategy;
import com.rabbitmq.stream.MessageHandler;
import com.rabbitmq.stream.OffsetSpecification;
import com.rabbitmq.stream.StreamDoesNotExistException;
import com.rabbitmq.stream.StreamException;
import com.rabbitmq.stream.StreamNotAvailableException;
import com.rabbitmq.stream.SubscriptionListener;
import com.rabbitmq.stream.codec.WrapperMessageBuilder;
import com.rabbitmq.stream.impl.AgentStateMachine.State;
import com.rabbitmq.stream.impl.Client.MessageListener;
import com.rabbitmq.stream.impl.Client.QueryOffsetResponse;
import com.rabbitmq.stream.impl.Client.Response;
import com.rabbitmq.stream.impl.CoordinatorUtils.ClientClosedException;
import com.rabbitmq.stream.impl.MonitoringTestUtils.ConsumerCoordinatorInfo;
import com.rabbitmq.stream.impl.Utils.ClientFactory;
import io.netty.channel.ConnectTimeoutException;
import io.netty.util.concurrent.DefaultEventExecutorGroup;
import io.netty.util.concurrent.EventExecutorGroup;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.stream.Stream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.mockito.stubbing.Answer;

public class ConsumersCoordinatorTest {

  static final int TIMEOUT_MS = 10_000;

  private static final SubscriptionListener NO_OP_SUBSCRIPTION_LISTENER = subscriptionContext -> {};
  private static final Runnable NO_OP_TRACKING_CLOSING_CALLBACK = () -> {};

  TestInfo info;
  @Mock StreamEnvironment environment;
  @Mock StreamConsumer consumer;
  @Mock Client locator;
  @Mock ClientFactory clientFactory;
  @Mock Client client;
  @Captor ArgumentCaptor<Byte> subscriptionIdCaptor;
  AutoCloseable mocks;

  ConsumersCoordinator coordinator;
  ScheduledExecutorService scheduledExecutorService;
  volatile Client.MetadataListener metadataListener;
  volatile Client.MessageListener messageListener;
  volatile Client.MessageIgnoredListener messageIgnoredListener;
  volatile Client.ChunkListener chunkListener;
  List<Client.MessageListener> messageListeners = new CopyOnWriteArrayList<>();
  volatile Client.ShutdownListener shutdownListener;
  List<Client.ShutdownListener> shutdownListeners =
      new CopyOnWriteArrayList<>(); // when we need several of them in the test
  List<Client.MetadataListener> metadataListeners =
      new CopyOnWriteArrayList<>(); // when we need several of them in the test

  static Duration ms(long ms) {
    return Duration.ofMillis(ms);
  }

  static Stream<Consumer<ConsumersCoordinatorTest>> disruptionArguments() {
    return Stream.of(
        namedConsumer(
            test ->
                test.shutdownListener.handle(
                    new Client.ShutdownContext(Client.ShutdownContext.ShutdownReason.UNKNOWN)),
            "disconnection"),
        namedConsumer(
            test ->
                test.metadataListener.handle(
                    "stream", Constants.RESPONSE_CODE_STREAM_NOT_AVAILABLE),
            "topology change"));
  }

  @BeforeEach
  void init(TestInfo info) {
    this.info = info;
    Client.ClientParameters clientParameters =
        new Client.ClientParameters() {
          @Override
          public Client.ClientParameters metadataListener(
              Client.MetadataListener metadataListener) {
            ConsumersCoordinatorTest.this.metadataListener = metadataListener;
            ConsumersCoordinatorTest.this.metadataListeners.add(metadataListener);
            return super.metadataListener(metadataListener);
          }

          @Override
          public Client.ClientParameters messageListener(Client.MessageListener messageListener) {
            ConsumersCoordinatorTest.this.messageListener = messageListener;
            ConsumersCoordinatorTest.this.messageListeners.add(messageListener);
            return super.messageListener(messageListener);
          }

          @Override
          public Client.ClientParameters messageIgnoredListener(
              Client.MessageIgnoredListener messageIgnoredListener) {
            ConsumersCoordinatorTest.this.messageIgnoredListener = messageIgnoredListener;
            return super.messageIgnoredListener(messageIgnoredListener);
          }

          @Override
          public Client.ClientParameters shutdownListener(
              Client.ShutdownListener shutdownListener) {
            ConsumersCoordinatorTest.this.shutdownListener = shutdownListener;
            ConsumersCoordinatorTest.this.shutdownListeners.add(shutdownListener);
            return super.shutdownListener(shutdownListener);
          }

          @Override
          public Client.ClientParameters chunkListener(Client.ChunkListener chunkListener) {
            ConsumersCoordinatorTest.this.chunkListener = chunkListener;
            return super.chunkListener(chunkListener);
          }
        };
    mocks = MockitoAnnotations.openMocks(this);
    StreamEnvironment.Locator l = new StreamEnvironment.Locator(-1, new Address("localhost", 5555));
    l.client(locator);
    when(environment.locator()).thenReturn(l);
    when(environment.locatorOperation(any())).thenCallRealMethod();
    when(environment.clientParametersCopy()).thenReturn(clientParameters);
    when(environment.addressResolver()).thenReturn(address -> address);
    when(environment.rpcTimeout()).thenReturn(Duration.ofSeconds(10));
    when(client.brokerVersion()).thenReturn("3.11.0");
    when(client.isOpen()).thenReturn(true);
    clientAdvertises(replica().get(0));
    // a bare executor, not createScheduledExecutorService(): it must not start any thread of its
    // own just by existing, only if actually given a task, so tests that override this stub before
    // subscribing (as all of them already do) leave nothing running to clean up
    scheduledExecutorService =
        Executors.newSingleThreadScheduledExecutor(
            ThreadUtils.threadFactory(info.getTestMethod().get().getName() + "-"));
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);

    coordinator =
        new ConsumersCoordinator(
            environment,
            ConsumersCoordinator.MAX_SUBSCRIPTIONS_PER_CLIENT,
            type -> "consumer-connection",
            clientFactory,
            false,
            brokerPicker(),
            null);
  }

  @AfterEach
  void tearDown() throws Exception {
    this.info = null;
    if (coordinator != null) {
      // just taking the opportunity to check toString() generates valid JSON
      MonitoringTestUtils.extract(coordinator);
    }
    if (scheduledExecutorService != null) {
      scheduledExecutorService.shutdownNow();
    }
    mocks.close();
    coordinator.close();
  }

  @Test
  void
      shouldRetryUntilGettingExactNodeWithAdvertisedHostNameClientFactoryAndNotExactNodeOnFirstTime() {
    ClientFactory cf =
        context ->
            Utils.connectToAdvertisedNodeClientFactory(clientFactory, Duration.ofMillis(1))
                .client(context);
    ConsumersCoordinator c =
        new ConsumersCoordinator(
            environment,
            ConsumersCoordinator.MAX_SUBSCRIPTIONS_PER_CLIENT,
            type -> "consumer-connection",
            cf,
            false,
            brokerPicker(),
            null);

    when(locator.metadata("stream")).thenReturn(metadata(null, replica()));
    when(clientFactory.client(any())).thenReturn(client);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(new Client.Response(Constants.RESPONSE_CODE_OK));
    when(client.serverAdvertisedHost()).thenReturn("foo").thenReturn(replica().get(0).getHost());
    when(client.serverAdvertisedPort()).thenReturn(42).thenReturn(replica().get(0).getPort());

    c.subscribe(
        consumer,
        "stream",
        OffsetSpecification.first(),
        null,
        NO_OP_SUBSCRIPTION_LISTENER,
        NO_OP_TRACKING_CLOSING_CALLBACK,
        (offset, message) -> {},
        Collections.emptyMap(),
        flowStrategy());
    verify(clientFactory, times(2)).client(any());
    verify(client, times(1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));
  }

  @Test
  void shouldGetExactNodeImmediatelyWithAdvertisedHostNameClientFactoryAndExactNodeOnFirstTime() {
    ClientFactory cf =
        context ->
            Utils.connectToAdvertisedNodeClientFactory(clientFactory, Duration.ofMillis(1))
                .client(context);
    ConsumersCoordinator c =
        new ConsumersCoordinator(
            environment,
            ConsumersCoordinator.MAX_SUBSCRIPTIONS_PER_CLIENT,
            type -> "consumer-connection",
            cf,
            false,
            brokerPicker(),
            null);

    when(locator.metadata("stream")).thenReturn(metadata(null, replica()));
    when(clientFactory.client(any())).thenReturn(client);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(new Client.Response(Constants.RESPONSE_CODE_OK));
    when(client.serverAdvertisedHost()).thenReturn(replica().get(0).getHost());
    when(client.serverAdvertisedPort()).thenReturn(replica().get(0).getPort());

    c.subscribe(
        consumer,
        "stream",
        OffsetSpecification.first(),
        null,
        NO_OP_SUBSCRIPTION_LISTENER,
        NO_OP_TRACKING_CLOSING_CALLBACK,
        (offset, message) -> {},
        Collections.emptyMap(),
        flowStrategy());
    verify(clientFactory, times(1)).client(any());
    verify(client, times(1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));
  }

  @Test
  void shouldAcceptCandidateNode() {
    ClientFactory cf =
        context ->
            Utils.connectToAdvertisedNodeClientFactory(clientFactory, Duration.ofMillis(1))
                .client(context);
    ConsumersCoordinator c =
        new ConsumersCoordinator(
            environment,
            ConsumersCoordinator.MAX_SUBSCRIPTIONS_PER_CLIENT,
            type -> "consumer-connection",
            cf,
            false,
            brokers -> brokers.get(0),
            null);

    when(locator.metadata("stream")).thenReturn(metadata(null, replicas()));
    when(clientFactory.client(any())).thenReturn(client);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(new Client.Response(Constants.RESPONSE_CODE_OK));
    when(client.serverAdvertisedHost()).thenReturn("foo").thenReturn(replicas().get(1).getHost());
    when(client.serverAdvertisedPort()).thenReturn(42).thenReturn(replicas().get(1).getPort());

    c.subscribe(
        consumer,
        "stream",
        OffsetSpecification.first(),
        null,
        NO_OP_SUBSCRIPTION_LISTENER,
        NO_OP_TRACKING_CLOSING_CALLBACK,
        (offset, message) -> {},
        Collections.emptyMap(),
        flowStrategy());
    verify(clientFactory, times(2)).client(any());
    verify(client, times(1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));
  }

  @Test
  @SuppressWarnings("unchecked")
  void shouldSubscribeWithEmptyPropertiesWithUnamedConsumer() {
    when(locator.metadata("stream")).thenReturn(metadata(leader(), replicas()));
    when(clientFactory.client(any())).thenReturn(client);
    ArgumentCaptor<Map<String, String>> subscriptionPropertiesArgumentCaptor =
        ArgumentCaptor.forClass(Map.class);
    when(client.subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            subscriptionPropertiesArgumentCaptor.capture(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(new Client.Response(Constants.RESPONSE_CODE_OK));

    coordinator.subscribe(
        consumer,
        "stream",
        OffsetSpecification.first(),
        null,
        NO_OP_SUBSCRIPTION_LISTENER,
        NO_OP_TRACKING_CLOSING_CALLBACK,
        (offset, message) -> {},
        Collections.emptyMap(),
        flowStrategy());
    verify(clientFactory, times(1)).client(any());
    verify(client, times(1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    assertThat(subscriptionPropertiesArgumentCaptor.getValue()).isEmpty();
  }

  @Test
  void subscribeShouldThrowExceptionWhenNoMetadataForTheStream() {
    assertThatThrownBy(
            () ->
                coordinator.subscribe(
                    consumer,
                    "stream",
                    OffsetSpecification.first(),
                    null,
                    NO_OP_SUBSCRIPTION_LISTENER,
                    NO_OP_TRACKING_CLOSING_CALLBACK,
                    (offset, message) -> {},
                    Collections.emptyMap(),
                    flowStrategy()))
        .isInstanceOf(StreamDoesNotExistException.class);
  }

  @Test
  void subscribeShouldThrowExceptionWhenStreamDoesNotExist() {
    when(locator.metadata("stream"))
        .thenReturn(metadata("stream", null, null, Constants.RESPONSE_CODE_STREAM_DOES_NOT_EXIST));
    assertThatThrownBy(
            () ->
                coordinator.subscribe(
                    consumer,
                    "stream",
                    OffsetSpecification.first(),
                    null,
                    NO_OP_SUBSCRIPTION_LISTENER,
                    NO_OP_TRACKING_CLOSING_CALLBACK,
                    (offset, message) -> {},
                    Collections.emptyMap(),
                    flowStrategy()))
        .isInstanceOf(StreamDoesNotExistException.class);
  }

  @Test
  void subscribePropagateExceptionWhenClientSubscriptionFails() throws Exception {
    when(locator.metadata("stream")).thenReturn(metadata(null, replicas()));

    when(clientFactory.client(any())).thenReturn(client);
    String exceptionMessage = "Could not get response in 10000 ms";
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenThrow(new StreamException(exceptionMessage));

    assertThatThrownBy(
            () ->
                coordinator.subscribe(
                    consumer,
                    "stream",
                    OffsetSpecification.first(),
                    null,
                    NO_OP_SUBSCRIPTION_LISTENER,
                    NO_OP_TRACKING_CLOSING_CALLBACK,
                    (offset, message) -> {},
                    Collections.emptyMap(),
                    flowStrategy()))
        .isInstanceOf(StreamException.class)
        .hasMessage(exceptionMessage);
    // the now-empty connection lingers for a bit before it actually closes
    waitAtMost(() -> coordinator.managerCount() == 0);
  }

  @Test
  void subscribeShouldThrowStreamExceptionWhenClientSubscribeReturnsNull() throws Exception {
    when(locator.metadata("stream")).thenReturn(metadata(null, replicas()));
    when(clientFactory.client(any())).thenReturn(client);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(null);

    assertThatThrownBy(
            () ->
                coordinator.subscribe(
                    consumer,
                    "stream",
                    OffsetSpecification.first(),
                    null,
                    NO_OP_SUBSCRIPTION_LISTENER,
                    NO_OP_TRACKING_CLOSING_CALLBACK,
                    (offset, message) -> {},
                    Collections.emptyMap(),
                    flowStrategy()))
        .isInstanceOf(StreamException.class);
    // the now-empty connection lingers for a bit before it actually closes
    waitAtMost(() -> coordinator.managerCount() == 0);
  }

  @Test
  void subscribeShouldThrowExceptionWhenMetadataResponseIsNotOk() {
    when(locator.metadata("stream"))
        .thenReturn(metadata("stream", null, null, Constants.RESPONSE_CODE_ACCESS_REFUSED));
    assertThatThrownBy(
            () ->
                coordinator.subscribe(
                    consumer,
                    "stream",
                    OffsetSpecification.first(),
                    null,
                    NO_OP_SUBSCRIPTION_LISTENER,
                    NO_OP_TRACKING_CLOSING_CALLBACK,
                    (offset, message) -> {},
                    Collections.emptyMap(),
                    flowStrategy()))
        .isExactlyInstanceOf(StreamException.class)
        .extracting(e -> ((StreamException) e).getCode())
        .isEqualTo(Constants.RESPONSE_CODE_ACCESS_REFUSED);
  }

  @Test
  void subscribeShouldThrowExceptionIfNoNodeAvailableForStream() {
    when(locator.metadata("stream")).thenReturn(metadata(null, null));
    assertThatThrownBy(
            () ->
                coordinator.subscribe(
                    consumer,
                    "stream",
                    OffsetSpecification.first(),
                    null,
                    NO_OP_SUBSCRIPTION_LISTENER,
                    NO_OP_TRACKING_CLOSING_CALLBACK,
                    (offset, message) -> {},
                    Collections.emptyMap(),
                    flowStrategy()))
        .isInstanceOf(IllegalStateException.class);
  }

  @Test
  void findCandidateNodesShouldReturnLeaderIfNoReplicas() {
    when(locator.metadata("stream")).thenReturn(metadata(leader(), null));
    assertThat(coordinator.findCandidateNodes("stream", false))
        .hasSize(1)
        .contains(leaderWrapper());
  }

  @Test
  void findCandidateNodesShouldReturnReplicasIfThereAreSome() {
    when(locator.metadata("stream")).thenReturn(metadata(null, replicas()));
    assertThat(coordinator.findCandidateNodes("stream", false))
        .hasSize(2)
        .hasSameElementsAs(replicaWrappers());
  }

  @Test
  void findCandidateNodesShouldReturnLeaderAndReplicasIfForceReplicaIsFalse() {
    when(locator.metadata("stream")).thenReturn(metadata(leader(), replicas()));
    assertThat(coordinator.findCandidateNodes("stream", false))
        .hasSize(3)
        .contains(leaderWrapper())
        .containsAll(replicaWrappers());
  }

  @Test
  void findCandidateNodesShouldReturnOnlyReplicasIfForceReplicaIsTrue() {
    when(locator.metadata("stream")).thenReturn(metadata(leader(), replicas()));
    assertThat(coordinator.findCandidateNodes("stream", true))
        .hasSize(2)
        .containsAll(replicaWrappers());
  }

  @Test
  void pickBrokerShouldPreferReplicas() {
    Client.Broker leader = leader();
    List<Client.Broker> replicas = replicas();
    AtomicInteger sequence = new AtomicInteger();
    Function<List<Client.Broker>, Client.Broker> picker =
        candidates -> candidates.get(sequence.getAndIncrement() % candidates.size());
    // never pick a leader if replicas are available
    List<Utils.BrokerWrapper> leaderAndOneReplica =
        Arrays.asList(leaderWrapper(), replicaWrappers().get(0));
    range(0, 10)
        .forEach(
            ignored -> {
              Client.Broker picked = pickBroker(picker, nodeWrappers());
              assertThat(picked).isNotEqualTo(leader).isIn(replicas);
              picked = pickBroker(picker, leaderAndOneReplica);
              assertThat(picked).isNotEqualTo(leader).isIn(replicas);
            });
    // pick the leader if it is the only one
    assertThat(pickBroker(picker, singletonList(leaderWrapper()))).isEqualTo(leader);
  }

  @Test
  void deprioritizeSuspectsShouldDropOnlySuspectAndNotExpiredCandidates() {
    Utils.BrokerWrapper replica1 = replicaWrappers().get(0);
    Utils.BrokerWrapper replica2 = replicaWrappers().get(1);
    List<Utils.BrokerWrapper> candidates = Arrays.asList(replica1, replica2);
    long now = 10_000L;

    assertThat(deprioritizeSuspects(candidates, new HashMap<>(), now))
        .as("no suspect entry at all")
        .containsExactlyInAnyOrder(replica1, replica2);

    Map<String, Long> suspectUntil = new HashMap<>();
    suspectUntil.put(Utils.keyForNode(replica1.broker()), now + 1_000L);
    assertThat(deprioritizeSuspects(candidates, suspectUntil, now))
        .as("replica1 still suspect, replica2 not")
        .containsExactly(replica2);

    suspectUntil.put(Utils.keyForNode(replica1.broker()), now - 1_000L);
    assertThat(deprioritizeSuspects(candidates, suspectUntil, now))
        .as("replica1's suspicion has expired")
        .containsExactlyInAnyOrder(replica1, replica2);

    suspectUntil.put(Utils.keyForNode(replica1.broker()), now + 1_000L);
    suspectUntil.put(Utils.keyForNode(replica2.broker()), now + 1_000L);
    assertThat(deprioritizeSuspects(candidates, suspectUntil, now))
        .as("everything suspect falls back to the full candidate list")
        .containsExactlyInAnyOrder(replica1, replica2);
  }

  @Test
  void watchdogShouldOnlyReDispatchAnAttemptOverdueByMoreThanTheThreshold() {
    long threshold = CoordinatorUtils.WATCHDOG_STUCK_THRESHOLD_NANOS;
    long now = threshold * 10;

    assertThat(watchdogShouldReDispatch(State.RECOVERING, now - threshold - 1, now))
        .as("overdue by more than the threshold")
        .isTrue();
    assertThat(watchdogShouldReDispatch(State.RECOVERING, now - threshold, now))
        .as("overdue by exactly the threshold, not yet")
        .isFalse();
    assertThat(watchdogShouldReDispatch(State.RECOVERING, now, now)).as("due right now").isFalse();
    assertThat(watchdogShouldReDispatch(State.RECOVERING, now + threshold * 5, now))
        .as("waiting out a back-off delay longer than the threshold is not being stuck")
        .isFalse();

    for (State state : new State[] {State.OPENING, State.ACTIVE, State.CLOSED}) {
      assertThat(watchdogShouldReDispatch(state, now - threshold - 1, now))
          .as("only a recovering subscription can be re-dispatched, not " + state)
          .isFalse();
    }

    // raw nanoTime() values can wrap, so the comparison must be a subtraction
    assertThat(
            watchdogShouldReDispatch(
                State.RECOVERING, Long.MAX_VALUE - 10, Long.MIN_VALUE + threshold))
        .as("due just before a wraparound, now well past it")
        .isTrue();
    assertThat(watchdogShouldReDispatch(State.RECOVERING, Long.MAX_VALUE - 10, Long.MIN_VALUE + 1))
        .as("due just before a wraparound, now just past it")
        .isFalse();
  }

  @Test
  void subscribeShouldSubscribeToStreamAndDispatchMessage_UnsubscribeShouldUnsubscribe() {
    when(locator.metadata("stream")).thenReturn(metadata(null, replicas()));

    when(clientFactory.client(any())).thenReturn(client);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(new Client.Response(Constants.RESPONSE_CODE_OK));

    AtomicInteger messageHandlerCalls = new AtomicInteger();
    AtomicInteger trackingClosingCallbackCalls = new AtomicInteger();
    Runnable closingRunnable =
        coordinator.subscribe(
            consumer,
            "stream",
            OffsetSpecification.first(),
            null,
            NO_OP_SUBSCRIPTION_LISTENER,
            () -> trackingClosingCallbackCalls.incrementAndGet(),
            (offset, message) -> messageHandlerCalls.incrementAndGet(),
            Collections.emptyMap(),
            flowStrategy());
    verify(clientFactory, times(1)).client(any());
    verify(client, times(1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    assertThat(messageHandlerCalls.get()).isEqualTo(0);
    messageListener.handle(
        subscriptionIdCaptor.getValue(), 0, 0, 0, null, new WrapperMessageBuilder().build());
    assertThat(messageHandlerCalls.get()).isEqualTo(1);

    when(client.unsubscribe(subscriptionIdCaptor.getValue()))
        .thenReturn(new Client.Response(Constants.RESPONSE_CODE_OK));

    closingRunnable.run();
    verify(client, times(1)).unsubscribe(subscriptionIdCaptor.getValue());
    assertThat(trackingClosingCallbackCalls).hasValue(1);

    messageListener.handle(
        subscriptionIdCaptor.getValue(), 0, 0, 0, null, new WrapperMessageBuilder().build());
    assertThat(messageHandlerCalls.get()).isEqualTo(1);
  }

  @Test
  void shouldNotUnsubscribeIfClientIsClosed() {
    when(locator.metadata("stream")).thenReturn(metadata(null, replicas()));

    when(clientFactory.client(any())).thenReturn(client);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(new Client.Response(Constants.RESPONSE_CODE_OK));

    Runnable closingRunnable =
        coordinator.subscribe(
            consumer,
            "stream",
            OffsetSpecification.first(),
            null,
            NO_OP_SUBSCRIPTION_LISTENER,
            () -> {},
            (offset, message) -> {},
            Collections.emptyMap(),
            flowStrategy());
    verify(clientFactory, times(1)).client(any());
    verify(client, times(1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    when(client.isOpen()).thenReturn(false);
    when(client.unsubscribe(subscriptionIdCaptor.getValue()))
        .thenReturn(new Client.Response(Constants.RESPONSE_CODE_OK));

    closingRunnable.run();
    verify(client, never()).unsubscribe(subscriptionIdCaptor.getValue());
  }

  @Test
  void subscribeShouldSubscribeToStreamAndDispatchMessageWithManySubscriptions() {
    when(locator.metadata("stream")).thenReturn(metadata(leader(), null));
    clientAdvertises(leader());

    when(clientFactory.client(any())).thenReturn(client);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(new Client.Response(Constants.RESPONSE_CODE_OK));

    Map<Byte, Integer> messageHandlerCalls = new ConcurrentHashMap<>();
    List<Runnable> closingRunnables = new ArrayList<>();
    for (int i = 0; i < ConsumersCoordinator.MAX_SUBSCRIPTIONS_PER_CLIENT; i++) {
      byte subId = b(i);
      Runnable closingRunnable =
          coordinator.subscribe(
              consumer,
              "stream",
              OffsetSpecification.first(),
              null,
              NO_OP_SUBSCRIPTION_LISTENER,
              NO_OP_TRACKING_CLOSING_CALLBACK,
              (offset, message) ->
                  messageHandlerCalls.compute(subId, (k, v) -> (v == null) ? 1 : ++v),
              Collections.emptyMap(),
              flowStrategy());
      closingRunnables.add(closingRunnable);
    }

    verify(clientFactory, times(1)).client(any());
    verify(client, times(ConsumersCoordinator.MAX_SUBSCRIPTIONS_PER_CLIENT))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    Runnable messageToEachSubscription =
        () ->
            subscriptionIdCaptor
                .getAllValues()
                .forEach(
                    subscriptionId -> {
                      messageListener.handle(
                          subscriptionId, 0, 0, 0, null, new WrapperMessageBuilder().build());
                    });
    messageToEachSubscription.run();
    assertThat(messageHandlerCalls).hasSize(ConsumersCoordinator.MAX_SUBSCRIPTIONS_PER_CLIENT);
    messageHandlerCalls.values().forEach(messageCount -> assertThat(messageCount).isEqualTo(1));

    when(client.unsubscribe(anyByte())).thenReturn(new Client.Response(Constants.RESPONSE_CODE_OK));

    closingRunnables.forEach(closingRunnable -> closingRunnable.run());

    verify(client, times(ConsumersCoordinator.MAX_SUBSCRIPTIONS_PER_CLIENT)).unsubscribe(anyByte());

    // simulating inbound messages again, but they should go nowhere
    messageToEachSubscription.run();
    assertThat(messageHandlerCalls).hasSize(ConsumersCoordinator.MAX_SUBSCRIPTIONS_PER_CLIENT);
    messageHandlerCalls.values().forEach(messageCount -> assertThat(messageCount).isEqualTo(1));
  }

  @Test
  void ignoredMessageShouldTriggerMessageProcessing() {
    when(locator.metadata("stream")).thenReturn(metadata(null, replicas()));

    when(clientFactory.client(any())).thenReturn(client);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(new Client.Response(Constants.RESPONSE_CODE_OK));

    AtomicInteger messageHandlerCalls = new AtomicInteger();
    AtomicReference<MessageHandler.Context> messageHandlerContext = new AtomicReference<>();
    AtomicInteger processedMessageCount = new AtomicInteger();
    ConsumerFlowStrategy.MessageProcessedCallback flowStrategyCallback =
        messageContext -> processedMessageCount.incrementAndGet();
    ConsumerFlowStrategy flowStrategy =
        new ConsumerFlowStrategy() {
          @Override
          public int initialCredits() {
            return 10;
          }

          @Override
          public MessageProcessedCallback start(Context context) {
            return flowStrategyCallback;
          }

          @Override
          public CreditUnit unit() {
            return CreditUnit.CHUNK;
          }
        };

    AtomicInteger trackingClosingCallbackCalls = new AtomicInteger();
    Runnable closingRunnable =
        coordinator.subscribe(
            consumer,
            "stream",
            OffsetSpecification.offset(2),
            null,
            NO_OP_SUBSCRIPTION_LISTENER,
            trackingClosingCallbackCalls::incrementAndGet,
            (context, message) -> {
              messageHandlerContext.set(context);
              messageHandlerCalls.incrementAndGet();
              context.processed();
            },
            Collections.emptyMap(),
            flowStrategy);
    verify(clientFactory, times(1)).client(any());
    verify(client, times(1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    Byte subId = subscriptionIdCaptor.getValue();
    messageIgnoredListener.ignored(subId, 0, 0, 0, flowStrategyCallback);
    assertThat(processedMessageCount).hasValue(1);
    messageIgnoredListener.ignored(subId, 1, 0, 0, flowStrategyCallback);
    assertThat(processedMessageCount).hasValue(2);

    assertThat(messageHandlerCalls.get()).isEqualTo(0);
    messageListener.handle(
        subId, 2, 0, 0, flowStrategyCallback, new WrapperMessageBuilder().build());
    assertThat(messageHandlerCalls.get()).isEqualTo(1);
    assertThat(processedMessageCount).hasValue(3);

    when(client.unsubscribe(subId)).thenReturn(new Client.Response(Constants.RESPONSE_CODE_OK));
    closingRunnable.run();
    verify(client, times(1)).unsubscribe(subId);
    assertThat(trackingClosingCallbackCalls).hasValue(1);
  }

  @Test
  void shouldRedistributeConsumerIfConnectionIsLost() throws Exception {
    scheduledExecutorService = createScheduledExecutorService();
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    Duration retryDelay = Duration.ofMillis(100);
    when(environment.recoveryBackOffDelayPolicy()).thenReturn(BackOffDelayPolicy.fixed(retryDelay));
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream"))
        .thenReturn(metadata(null, replica()))
        .thenReturn(metadata(null, replica())) // for the second consumer
        .thenReturn(metadata(null, emptyList()))
        .thenReturn(metadata(null, emptyList()))
        .thenReturn(metadata(null, replica()));

    when(clientFactory.client(any())).thenReturn(client);
    AtomicInteger subscriptionCount = new AtomicInteger(0);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenAnswer(
            invocation -> {
              subscriptionCount.incrementAndGet();
              return new Client.Response(Constants.RESPONSE_CODE_OK);
            });

    StreamConsumer consumerClosedAfterConnectionLost = mock(StreamConsumer.class);
    when(consumerClosedAfterConnectionLost.isOpen()).thenReturn(false);

    AtomicInteger messageHandlerCalls = new AtomicInteger();
    Runnable closingRunnable =
        coordinator.subscribe(
            consumer,
            "stream",
            OffsetSpecification.first(),
            null,
            NO_OP_SUBSCRIPTION_LISTENER,
            NO_OP_TRACKING_CLOSING_CALLBACK,
            (offset, message) -> messageHandlerCalls.incrementAndGet(),
            Collections.emptyMap(),
            flowStrategy());
    verify(clientFactory, times(1)).client(any());
    verify(client, times(1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    assertThat(messageHandlerCalls.get()).isEqualTo(0);
    messageListener.handle(
        subscriptionIdCaptor.getAllValues().get(0),
        1,
        0,
        0,
        null,
        new WrapperMessageBuilder().build());
    assertThat(messageHandlerCalls.get()).isEqualTo(1);

    coordinator.subscribe(
        consumerClosedAfterConnectionLost,
        "stream",
        OffsetSpecification.first(),
        null,
        NO_OP_SUBSCRIPTION_LISTENER,
        NO_OP_TRACKING_CLOSING_CALLBACK,
        (offset, message) -> {},
        Collections.emptyMap(),
        flowStrategy());

    verify(client, times(1 + 1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    shutdownListener.handle(
        new Client.ShutdownContext(Client.ShutdownContext.ShutdownReason.UNKNOWN));

    // the second consumer does not re-subscribe because it returns it is not open
    waitAtMost(() -> subscriptionCount.get() == 2 + 1);

    // the consumer connection should be reset after the connection disruption
    verify(consumer, times(1)).setSubscriptionClient(isNull());

    verify(client, times(2 + 1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    assertThat(messageHandlerCalls.get()).isEqualTo(1);
    messageListener.handle(
        subscriptionIdCaptor.getAllValues().get(0),
        0,
        0,
        0,
        null,
        new WrapperMessageBuilder().build());
    assertThat(messageHandlerCalls.get()).isEqualTo(2);

    when(client.unsubscribe(subscriptionIdCaptor.getValue()))
        .thenReturn(new Client.Response(Constants.RESPONSE_CODE_OK));

    closingRunnable.run();
    verify(client, times(1)).unsubscribe(subscriptionIdCaptor.getValue());

    messageListener.handle(
        subscriptionIdCaptor.getValue(), 0, 0, 0, null, new WrapperMessageBuilder().build());
    assertThat(messageHandlerCalls.get()).isEqualTo(2);
  }

  // named after the old behaviour, where a second trigger was dropped by the in-flight attempt.
  // it now supersedes it instead, and the two triggers still converge on a single subscription
  @Test
  void overlappingRecoveryTriggersShouldConvergeOnOneSubscription() throws Exception {
    scheduledExecutorService = createScheduledExecutorService(2);
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    Duration retryDelay = Duration.ofMillis(100);
    when(environment.recoveryBackOffDelayPolicy()).thenReturn(BackOffDelayPolicy.fixed(retryDelay));
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream")).thenReturn(metadata(null, replica()));

    when(clientFactory.client(any())).thenReturn(client);
    AtomicInteger subscriptionCount = new AtomicInteger(0);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenAnswer(
            invocation -> {
              subscriptionCount.incrementAndGet();
              return new Client.Response(Constants.RESPONSE_CODE_OK);
            });

    String trackingReference = "reference";

    when(client.queryOffset(trackingReference, "stream"))
        .thenReturn(new QueryOffsetResponse(Constants.RESPONSE_CODE_OK, 0L)) // first subscription
        .thenAnswer(
            invocation -> {
              // during recovery, we trigger another disconnection
              shutdownListener.handle(
                  new Client.ShutdownContext(Client.ShutdownContext.ShutdownReason.UNKNOWN));
              Thread.sleep(retryDelay.multipliedBy(3).toMillis());
              throw new TimeoutStreamException("");
            })
        .thenReturn(new QueryOffsetResponse(Constants.RESPONSE_CODE_OK, 0L));

    AtomicInteger messageHandlerCalls = new AtomicInteger();
    coordinator.subscribe(
        consumer,
        "stream",
        OffsetSpecification.first(),
        trackingReference,
        NO_OP_SUBSCRIPTION_LISTENER,
        NO_OP_TRACKING_CLOSING_CALLBACK,
        (offset, message) -> messageHandlerCalls.incrementAndGet(),
        Collections.emptyMap(),
        flowStrategy());
    verify(clientFactory, times(1)).client(any());
    verify(client, times(1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    shutdownListener.handle(
        new Client.ShutdownContext(Client.ShutdownContext.ShutdownReason.UNKNOWN));

    waitAtMost(
        () -> subscriptionCount.get() == 1 + 1,
        () -> format("Subscription count is %s", subscriptionCount.get()));

    verify(consumer, times(1)).setSubscriptionClient(isNull());
    verify(client, times(1 + 1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));
  }

  @Test
  void shouldRedistributeConsumerOnMetadataUpdate() throws Exception {
    BackOffDelayPolicy delayPolicy = fixedWithInitialDelay(ms(100), ms(100));
    when(environment.topologyUpdateBackOffDelayPolicy()).thenReturn(delayPolicy);
    scheduledExecutorService = createScheduledExecutorService();
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream")).thenReturn(metadata(null, replicas()));

    when(clientFactory.client(any())).thenReturn(client);

    StreamConsumer consumerClosedAfterMetadataUpdate = mock(StreamConsumer.class);
    when(consumerClosedAfterMetadataUpdate.isOpen()).thenReturn(false);

    AtomicInteger subscriptionCount = new AtomicInteger(0);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenAnswer(
            invocation -> {
              subscriptionCount.incrementAndGet();
              return responseOk();
            });

    AtomicInteger messageHandlerCalls = new AtomicInteger();
    Runnable closingRunnable =
        coordinator.subscribe(
            consumer,
            "stream",
            OffsetSpecification.first(),
            null,
            NO_OP_SUBSCRIPTION_LISTENER,
            NO_OP_TRACKING_CLOSING_CALLBACK,
            (offset, message) -> messageHandlerCalls.incrementAndGet(),
            Collections.emptyMap(),
            flowStrategy());
    verify(clientFactory, times(1)).client(any());
    verify(client, times(1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    coordinator.subscribe(
        consumerClosedAfterMetadataUpdate,
        "stream",
        OffsetSpecification.first(),
        null,
        NO_OP_SUBSCRIPTION_LISTENER,
        NO_OP_TRACKING_CLOSING_CALLBACK,
        (offset, message) -> {},
        Collections.emptyMap(),
        flowStrategy());

    verify(client, times(1 + 1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    assertThat(messageHandlerCalls.get()).isEqualTo(0);
    firstMessageListener()
        .handle(
            subscriptionIdCaptor.getAllValues().get(0),
            1,
            0,
            0,
            null,
            new WrapperMessageBuilder().build());
    assertThat(messageHandlerCalls.get()).isEqualTo(1);

    this.metadataListeners.forEach(
        ml -> ml.handle("stream", Constants.RESPONSE_CODE_STREAM_NOT_AVAILABLE));

    // the consumer connection should be reset after the metadata update. Asynchronously now:
    // the netty thread only posts the event, because detaching notifies a single active consumer
    // it became inactive, which is user code
    verify(consumer, timeout(TIMEOUT_MS).times(1)).setSubscriptionClient(isNull());

    // the second consumer does not re-subscribe because it returns it is not open
    waitAtMost(() -> subscriptionCount.get() == 2 + 1);
    verify(client, times(2 + 1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    assertThat(messageHandlerCalls.get()).isEqualTo(1);
    // listener is per manager (connection), so it can have been disposed of,
    // depending on which replica is chosen
    // we dispatch to all of them, we should have only one subscription active
    // we use the latest subscription ID though
    this.messageListeners.forEach(
        l -> {
          l.handle(
              subscriptionIdCaptor.getValue(), 0, 0, 0, null, new WrapperMessageBuilder().build());
        });

    assertThat(messageHandlerCalls.get()).isEqualTo(2);

    when(client.unsubscribe(subscriptionIdCaptor.getValue())).thenReturn(responseOk());

    closingRunnable.run();
    verify(client, times(1)).unsubscribe(subscriptionIdCaptor.getValue());

    lastMessageListener()
        .handle(
            subscriptionIdCaptor.getValue(), 0, 0, 0, null, new WrapperMessageBuilder().build());
    assertThat(messageHandlerCalls.get()).isEqualTo(2);

    // the now-empty connection lingers for a bit before it actually closes
    waitAtMost(() -> coordinator.managerCount() == 0);
  }

  @Test
  void shouldRetryRedistributionIfMetadataIsNotUpdatedImmediately() throws Exception {
    BackOffDelayPolicy delayPolicy = fixedWithInitialDelay(ms(100), ms(100));
    when(environment.topologyUpdateBackOffDelayPolicy()).thenReturn(delayPolicy);
    scheduledExecutorService = createScheduledExecutorService();
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream"))
        .thenReturn(metadata(null, replicas()))
        .thenReturn(metadata(null, emptyList()))
        .thenReturn(metadata(null, emptyList()))
        .thenReturn(metadata(null, replicas()));

    when(clientFactory.client(any())).thenReturn(client);
    AtomicInteger subscriptionCount = new AtomicInteger(0);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .then(
            invocation -> {
              subscriptionCount.incrementAndGet();
              return responseOk();
            });

    AtomicInteger messageHandlerCalls = new AtomicInteger();
    Runnable closingRunnable =
        coordinator.subscribe(
            consumer,
            "stream",
            OffsetSpecification.first(),
            null,
            NO_OP_SUBSCRIPTION_LISTENER,
            NO_OP_TRACKING_CLOSING_CALLBACK,
            (offset, message) -> messageHandlerCalls.incrementAndGet(),
            Collections.emptyMap(),
            flowStrategy());
    verify(clientFactory, times(1)).client(any());
    verify(client, times(1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    assertThat(messageHandlerCalls.get()).isEqualTo(0);
    messageListener.handle(
        subscriptionIdCaptor.getValue(), 1, 0, 0, null, new WrapperMessageBuilder().build());
    assertThat(messageHandlerCalls.get()).isEqualTo(1);

    metadataListener.handle("stream", Constants.RESPONSE_CODE_STREAM_NOT_AVAILABLE);

    waitAtMost(() -> subscriptionCount.get() == 2);

    verify(client, times(2))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    assertThat(messageHandlerCalls.get()).isEqualTo(1);
    messageListener.handle(
        subscriptionIdCaptor.getValue(), 0, 0, 0, null, new WrapperMessageBuilder().build());
    assertThat(messageHandlerCalls.get()).isEqualTo(2);

    when(client.unsubscribe(subscriptionIdCaptor.getValue()))
        .thenReturn(new Client.Response(Constants.RESPONSE_CODE_OK));

    closingRunnable.run();
    verify(client, times(1)).unsubscribe(subscriptionIdCaptor.getValue());

    messageListener.handle(
        subscriptionIdCaptor.getValue(), 0, 0, 0, null, new WrapperMessageBuilder().build());
    assertThat(messageHandlerCalls.get()).isEqualTo(2);

    // the now-empty connection lingers for a bit before it actually closes
    waitAtMost(() -> coordinator.managerCount() == 0);
  }

  @Test
  void metadataUpdateDuringInFlightSubscriptionShouldNotAffectOtherSubscriptions() {
    when(locator.metadata("stream")).thenReturn(metadata("stream", null, replica()));
    when(locator.metadata("other")).thenReturn(metadata("other", null, replica()));
    when(clientFactory.client(any())).thenReturn(client);
    when(client.unsubscribe(anyByte())).thenReturn(responseOk());
    when(client.subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .then(
            invocation -> {
              if ("stream".equals(invocation.getArgument(1))) {
                // the stream becomes unavailable while its subscription is in flight
                metadataListener.handle("stream", Constants.RESPONSE_CODE_STREAM_NOT_AVAILABLE);
                // barrier: the listener's loop task has run once this returns
                coordinator.managerCount();
              }
              return responseOk();
            });

    // fill all the slots, so that the unrelated subscription ends up on slot 255
    List<Runnable> closingRunnables = new ArrayList<>();
    AtomicInteger lastSlotMessageCount = new AtomicInteger();
    for (int i = 0; i < MAX_SUBSCRIPTIONS_PER_CLIENT; i++) {
      MessageHandler messageHandler =
          i == MAX_SUBSCRIPTIONS_PER_CLIENT - 1
              ? (offset, message) -> lastSlotMessageCount.incrementAndGet()
              : (offset, message) -> {};
      closingRunnables.add(subscribe(consumer, "other", messageHandler));
    }
    // frees slot 0, which the next subscription gets
    closingRunnables.get(0).run();

    assertThatThrownBy(() -> subscribe(consumer, "stream", (offset, message) -> {}))
        .isInstanceOf(StreamNotAvailableException.class);
    verify(clientFactory, times(1)).client(any());
    verify(client, times(1))
        .subscribe(
            eq(b(0)),
            eq("stream"),
            any(),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    messageListener.handle(b(255), 0, 0, 0, null, new WrapperMessageBuilder().build());
    assertThat(lastSlotMessageCount).hasValue(1);
    verify(client, never()).unsubscribe(b(255));
  }

  @Test
  void lateSlotReleaseShouldNotFreeAReusedSlot() {
    when(locator.metadata("stream")).thenReturn(metadata("stream", null, replica()));
    when(locator.metadata("blocked")).thenReturn(metadata("blocked", null, replica()));
    when(locator.metadata("other")).thenReturn(metadata("other", null, replica()));
    when(clientFactory.client(any())).thenReturn(client);
    when(client.unsubscribe(anyByte())).thenReturn(responseOk());
    when(client.subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(responseOk());

    Runnable closeUnderTest = subscribe(consumer, "stream", (offset, message) -> {});
    byte slotUnderTest = 0;
    // their recovery effects occupy every recovery thread, which holds the effect that would
    // detach the subscription under test
    CountDownLatch blockersReleased = new CountDownLatch(1);
    int blockerCount = 4;
    for (int i = 0; i < blockerCount; i++) {
      StreamConsumer blocker = mock(StreamConsumer.class);
      doAnswer(
              invocation -> {
                blockersReleased.await(10, TimeUnit.SECONDS);
                return null;
              })
          .when(blocker)
          .markRecovering();
      subscribe(blocker, "blocked", (offset, message) -> {});
    }
    // fill the remaining slots, so that the next subscription reuses the slot under test
    for (int i = blockerCount + 1; i < MAX_SUBSCRIPTIONS_PER_CLIENT; i++) {
      subscribe(consumer, "other", (offset, message) -> {});
    }

    try {
      metadataListener.handle("blocked", Constants.RESPONSE_CODE_STREAM_NOT_AVAILABLE);
      metadataListener.handle("stream", Constants.RESPONSE_CODE_STREAM_NOT_AVAILABLE);
      // barriers: the listeners' loop tasks, then the events they posted, have run
      coordinator.managerCount();
      coordinator.managerCount();
      AtomicInteger newOwnerMessageCount = new AtomicInteger();
      subscribe(consumer, "other", (offset, message) -> newOwnerMessageCount.incrementAndGet());
      verify(client, times(1))
          .subscribe(
              eq(slotUnderTest),
              eq("other"),
              any(),
              anyInt(),
              anyMap(),
              any(ConsumerFlowStrategy.CreditUnit.class));

      // the subscription under test is closed before its detach effect runs
      closeUnderTest.run();
      verify(client, never()).unsubscribe(slotUnderTest);

      messageListener.handle(slotUnderTest, 0, 0, 0, null, new WrapperMessageBuilder().build());
      assertThat(newOwnerMessageCount).hasValue(1);
    } finally {
      blockersReleased.countDown();
    }
  }

  @Test
  void consumerShouldRecoverAgainIfConnectionDiesRightAfterSubscribe() {
    scheduledExecutorService = createScheduledExecutorService();
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    when(environment.recoveryBackOffDelayPolicy()).thenReturn(BackOffDelayPolicy.fixed(ms(50)));
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream")).thenReturn(metadata(null, replica()));
    when(client.subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(responseOk());
    AtomicBoolean client2Open = new AtomicBoolean(true);
    Client client2 = mockClient(client2Open);
    Client client3 = mockClient(new AtomicBoolean(true));
    when(client2.subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .then(
            invocation -> {
              // the broker accepted the subscription, but the connection dies before the
              // response makes it back to the attempt
              client2Open.set(false);
              shutdownListener.handle(
                  new Client.ShutdownContext(Client.ShutdownContext.ShutdownReason.UNKNOWN));
              return responseOk();
            });
    when(clientFactory.client(any())).thenReturn(client, client2, client3);

    subscribe(consumer, "stream", (offset, message) -> {});
    shutdownListener.handle(
        new Client.ShutdownContext(Client.ShutdownContext.ShutdownReason.UNKNOWN));

    verify(client3, timeout(10_000))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));
    // the initial subscription, then the recovery on the third connection
    verify(consumer, timeout(10_000).times(2)).markOpen();
    verify(consumer, after(300).times(2)).markOpen();
  }

  @Test
  void subscriptionShouldFailIfConnectionDiesRightAfterSubscribe() throws Exception {
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream")).thenReturn(metadata(null, replica()));
    AtomicBoolean clientOpen = new AtomicBoolean(true);
    Client client = mockClient(clientOpen);
    when(client.subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .then(
            invocation -> {
              clientOpen.set(false);
              shutdownListener.handle(
                  new Client.ShutdownContext(Client.ShutdownContext.ShutdownReason.UNKNOWN));
              return responseOk();
            });
    when(clientFactory.client(any())).thenReturn(client);

    assertThatThrownBy(() -> subscribe(consumer, "stream", (offset, message) -> {}))
        .isInstanceOf(ClientClosedException.class);
    verify(consumer, after(300).never()).markOpen();
    waitAtMost(() -> coordinator.managerCount() == 0);
  }

  @Test
  void consumerShouldRecoverAgainIfStreamBecomesUnavailableDuringSubscribe() {
    scheduledExecutorService = createScheduledExecutorService();
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    when(environment.recoveryBackOffDelayPolicy()).thenReturn(BackOffDelayPolicy.fixed(ms(50)));
    when(environment.topologyUpdateBackOffDelayPolicy())
        .thenReturn(BackOffDelayPolicy.fixed(ms(50)));
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream")).thenReturn(metadata(null, replica()));
    when(client.subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(responseOk());
    Client client2 = mockClient(new AtomicBoolean(true));
    AtomicBoolean firstSubscribe = new AtomicBoolean(true);
    when(client2.subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .then(
            invocation -> {
              if (firstSubscribe.getAndSet(false)) {
                // the broker accepted the subscription, then dropped it with the stream
                metadataListener.handle("stream", Constants.RESPONSE_CODE_STREAM_NOT_AVAILABLE);
              }
              return responseOk();
            });
    when(clientFactory.client(any())).thenReturn(client, client2);

    subscribe(consumer, "stream", (offset, message) -> {});
    shutdownListener.handle(
        new Client.ShutdownContext(Client.ShutdownContext.ShutdownReason.UNKNOWN));

    ArgumentCaptor<Byte> subscriptionIds = ArgumentCaptor.forClass(Byte.class);
    verify(client2, timeout(10_000).times(2))
        .subscribe(
            subscriptionIds.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));
    verify(client2, timeout(10_000)).unsubscribe(subscriptionIds.getAllValues().get(0));
    verify(consumer, timeout(10_000).times(2)).markOpen();
    verify(client2, after(300).times(1)).unsubscribe(anyByte());
  }

  @Test
  void poisonOfASupersededAttemptShouldNotInvalidateTheNextOne() {
    scheduledExecutorService = createScheduledExecutorService();
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    when(environment.recoveryBackOffDelayPolicy()).thenReturn(BackOffDelayPolicy.fixed(ms(50)));
    when(environment.topologyUpdateBackOffDelayPolicy())
        .thenReturn(BackOffDelayPolicy.fixed(ms(50)));
    when(consumer.isOpen()).thenReturn(true);
    AtomicInteger opened = new AtomicInteger();
    doAnswer(invocation -> opened.incrementAndGet()).when(consumer).markOpen();
    when(locator.metadata("stream")).thenReturn(metadata(null, replica()));
    when(client.subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(responseOk());
    Client client2 = mockClient(new AtomicBoolean(true));
    AtomicInteger subscribeCount = new AtomicInteger();
    when(client2.subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .then(
            invocation -> {
              if (subscribeCount.incrementAndGet() == 1) {
                metadataListener.handle("stream", Constants.RESPONSE_CODE_STREAM_NOT_AVAILABLE);
              }
              return responseOk();
            });
    AtomicBoolean firstUnsubscribe = new AtomicBoolean(true);
    when(client2.unsubscribe(anyByte()))
        .then(
            invocation -> {
              if (firstUnsubscribe.getAndSet(false)) {
                // the superseded attempt's release lags behind the next attempt
                waitAtMost(() -> opened.get() == 2 || subscribeCount.get() >= 3);
              }
              return responseOk();
            });
    when(clientFactory.client(any())).thenReturn(client, client2);

    subscribe(consumer, "stream", (offset, message) -> {});
    shutdownListener.handle(
        new Client.ShutdownContext(Client.ShutdownContext.ShutdownReason.UNKNOWN));

    verify(consumer, timeout(10_000).times(2)).markOpen();
    verify(client2, after(300).times(2))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));
    verify(client2, times(1)).unsubscribe(anyByte());
  }

  @Test
  void subscriptionShouldFailIfStreamBecomesUnavailableDuringSubscribe() {
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream")).thenReturn(metadata(null, replica()));
    when(clientFactory.client(any())).thenReturn(client);
    when(client.unsubscribe(anyByte())).thenReturn(responseOk());
    when(client.subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .then(
            invocation -> {
              metadataListener.handle("stream", Constants.RESPONSE_CODE_STREAM_NOT_AVAILABLE);
              return responseOk();
            });

    assertThatThrownBy(() -> subscribe(consumer, "stream", (offset, message) -> {}))
        .isInstanceOf(StreamNotAvailableException.class);
    verify(client, timeout(10_000)).unsubscribe(anyByte());
    verify(consumer, never()).markOpen();
  }

  private Runnable subscribe(
      StreamConsumer consumer, String stream, MessageHandler messageHandler) {
    return coordinator.subscribe(
        consumer,
        stream,
        OffsetSpecification.first(),
        null,
        NO_OP_SUBSCRIPTION_LISTENER,
        NO_OP_TRACKING_CLOSING_CALLBACK,
        messageHandler,
        Collections.emptyMap(),
        flowStrategy());
  }

  @Test
  void metadataUpdate_shouldCloseConsumerIfStreamIsDeleted() throws Exception {
    BackOffDelayPolicy delayPolicy = fixedWithInitialDelay(ms(50), ms(50));
    when(environment.topologyUpdateBackOffDelayPolicy()).thenReturn(delayPolicy);
    scheduledExecutorService = createScheduledExecutorService();
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream"))
        .thenReturn(metadata(null, replicas()))
        .thenReturn(metadata("stream", null, null, Constants.RESPONSE_CODE_STREAM_DOES_NOT_EXIST));

    when(clientFactory.client(any())).thenReturn(client);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(new Client.Response(Constants.RESPONSE_CODE_OK));

    AtomicInteger messageHandlerCalls = new AtomicInteger();
    coordinator.subscribe(
        consumer,
        "stream",
        OffsetSpecification.first(),
        null,
        NO_OP_SUBSCRIPTION_LISTENER,
        NO_OP_TRACKING_CLOSING_CALLBACK,
        (offset, message) -> messageHandlerCalls.incrementAndGet(),
        Collections.emptyMap(),
        flowStrategy());
    verify(clientFactory, times(1)).client(any());
    verify(client, times(1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    assertThat(messageHandlerCalls.get()).isEqualTo(0);
    messageListener.handle(
        subscriptionIdCaptor.getValue(), 1, 0, 0, null, new WrapperMessageBuilder().build());
    assertThat(messageHandlerCalls.get()).isEqualTo(1);

    metadataListener.handle("stream", Constants.RESPONSE_CODE_STREAM_NOT_AVAILABLE);

    Thread.sleep(delayPolicy.delay(0).toMillis() * 5);

    verify(consumer, times(1)).closeAfterStreamDeletion();
    verify(client, times(1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));
    verify(client, times(0)).unsubscribe(anyByte());

    // the now-empty connection lingers for a bit before it actually closes
    waitAtMost(() -> coordinator.managerCount() == 0);
  }

  @Test
  void metadataUpdate_shouldCloseConsumerIfRetryTimeoutIsReached() throws Exception {
    Duration retryTimeout = Duration.ofMillis(200);
    BackOffDelayPolicy delayPolicy = fixedWithInitialDelay(ms(50), ms(50), ms(200));
    when(environment.topologyUpdateBackOffDelayPolicy()).thenReturn(delayPolicy);
    scheduledExecutorService = createScheduledExecutorService();
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream"))
        .thenReturn(metadata(null, replicas()))
        .thenThrow(new IllegalStateException());

    when(clientFactory.client(any())).thenReturn(client);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(new Client.Response(Constants.RESPONSE_CODE_OK));

    AtomicInteger messageHandlerCalls = new AtomicInteger();
    coordinator.subscribe(
        consumer,
        "stream",
        OffsetSpecification.first(),
        null,
        NO_OP_SUBSCRIPTION_LISTENER,
        NO_OP_TRACKING_CLOSING_CALLBACK,
        (offset, message) -> messageHandlerCalls.incrementAndGet(),
        Collections.emptyMap(),
        flowStrategy());
    verify(clientFactory, times(1)).client(any());
    verify(client, times(1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    assertThat(messageHandlerCalls.get()).isEqualTo(0);
    messageListener.handle(
        subscriptionIdCaptor.getValue(), 1, 0, 0, null, new WrapperMessageBuilder().build());
    assertThat(messageHandlerCalls.get()).isEqualTo(1);

    metadataListener.handle("stream", Constants.RESPONSE_CODE_STREAM_NOT_AVAILABLE);

    Thread.sleep(delayPolicy.delay(0).toMillis() + retryTimeout.toMillis() * 2);

    verify(consumer, times(1)).closeAfterStreamDeletion();
    verify(client, times(1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));
    verify(client, times(0)).unsubscribe(anyByte());

    // the now-empty connection lingers for a bit before it actually closes
    waitAtMost(() -> coordinator.managerCount() == 0);
  }

  @ParameterizedTest
  @ValueSource(ints = {50, ConsumersCoordinator.MAX_SUBSCRIPTIONS_PER_CLIENT})
  void shouldUseNewClientsForMoreThanMaxSubscriptionsAndCloseClientAfterUnsubscriptions(
      int maxConsumersByConnection) {
    when(locator.metadata("stream")).thenReturn(metadata(leader(), null));
    clientAdvertises(leader());

    when(clientFactory.client(any())).thenReturn(client);

    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(new Client.Response(Constants.RESPONSE_CODE_OK));
    when(client.isOpen()).thenReturn(true);

    int extraSubscriptionCount = maxConsumersByConnection / 5;
    int subscriptionCount = maxConsumersByConnection + extraSubscriptionCount;

    coordinator =
        new ConsumersCoordinator(
            environment,
            maxConsumersByConnection,
            type -> "consumer-connection",
            clientFactory,
            false,
            brokerPicker(),
            null);

    List<Runnable> closingRunnables =
        range(0, subscriptionCount)
            .mapToObj(
                i ->
                    coordinator.subscribe(
                        consumer,
                        "stream",
                        OffsetSpecification.first(),
                        null,
                        NO_OP_SUBSCRIPTION_LISTENER,
                        NO_OP_TRACKING_CLOSING_CALLBACK,
                        (offset, message) -> {},
                        Collections.emptyMap(),
                        flowStrategy()))
            .collect(toList());

    verify(clientFactory, times(2)).client(any());
    verify(client, times(subscriptionCount))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    when(client.unsubscribe(anyByte())).thenReturn(new Client.Response(Constants.RESPONSE_CODE_OK));

    // we reverse the subscription list to remove the lasts first
    // this frees the second client that should get closed
    Collections.reverse(closingRunnables);
    new ArrayList<>(closingRunnables)
        .stream()
            .limit(subscriptionCount - extraSubscriptionCount * 2)
            .forEach(
                closingRunnable -> {
                  closingRunnable.run();
                  closingRunnables.remove(closingRunnable);
                });

    // the now-empty connection lingers for a bit before it actually closes
    verify(client, timeout(TIMEOUT_MS).times(1)).close();

    closingRunnables.forEach(Runnable::run);

    verify(client, timeout(TIMEOUT_MS).times(2)).close();
  }

  @Test
  void shouldRemoveClientSubscriptionManagerFromPoolAfterConnectionDies() throws Exception {
    scheduledExecutorService = createScheduledExecutorService();
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    Duration retryDelay = Duration.ofMillis(100);
    when(environment.recoveryBackOffDelayPolicy()).thenReturn(BackOffDelayPolicy.fixed(retryDelay));
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream")).thenReturn(metadata(null, replicas().subList(0, 1)));

    when(clientFactory.client(any())).thenReturn(client);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(new Client.Response(Constants.RESPONSE_CODE_OK));

    int extraSubscriptionCount = ConsumersCoordinator.MAX_SUBSCRIPTIONS_PER_CLIENT / 5;
    int subscriptionCount =
        ConsumersCoordinator.MAX_SUBSCRIPTIONS_PER_CLIENT + extraSubscriptionCount;
    range(0, subscriptionCount)
        .forEach(
            i -> {
              coordinator.subscribe(
                  consumer,
                  "stream",
                  OffsetSpecification.first(),
                  null,
                  NO_OP_SUBSCRIPTION_LISTENER,
                  NO_OP_TRACKING_CLOSING_CALLBACK,
                  (offset, message) -> {},
                  Collections.emptyMap(),
                  flowStrategy());
            });
    // the extra is allocated on another client from the same pool
    verify(clientFactory, times(2)).client(any());
    verify(client, times(subscriptionCount))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    // let's kill the first client connection
    shutdownListeners
        .get(0)
        .handle(new Client.ShutdownContext(Client.ShutdownContext.ShutdownReason.UNKNOWN));

    Thread.sleep(retryDelay.toMillis() * 5);

    // the MAX consumers must have been re-allocated to the existing client and a new one
    // let's add a new subscription to make sure we are still using the same pool
    coordinator.subscribe(
        consumer,
        "stream",
        OffsetSpecification.first(),
        null,
        NO_OP_SUBSCRIPTION_LISTENER,
        NO_OP_TRACKING_CLOSING_CALLBACK,
        (offset, message) -> {},
        Collections.emptyMap(),
        flowStrategy());

    verify(clientFactory, times(2 + 1)).client(any());
    verify(client, times(subscriptionCount + ConsumersCoordinator.MAX_SUBSCRIPTIONS_PER_CLIENT + 1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));
  }

  @Test
  void shouldRemoveClientSubscriptionManagerFromPoolIfEmptyAfterMetadataUpdate() throws Exception {
    BackOffDelayPolicy delayPolicy = fixedWithInitialDelay(ms(50), ms(50));
    when(environment.topologyUpdateBackOffDelayPolicy()).thenReturn(delayPolicy);
    scheduledExecutorService = createScheduledExecutorService();
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream")).thenReturn(metadata(null, replicas().subList(0, 1)));

    when(clientFactory.client(any())).thenReturn(client);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(new Client.Response(Constants.RESPONSE_CODE_OK));

    int extraSubscriptionCount = ConsumersCoordinator.MAX_SUBSCRIPTIONS_PER_CLIENT / 5;
    int subscriptionCount =
        ConsumersCoordinator.MAX_SUBSCRIPTIONS_PER_CLIENT + extraSubscriptionCount;
    range(0, subscriptionCount)
        .forEach(
            i -> {
              coordinator.subscribe(
                  consumer,
                  "stream",
                  OffsetSpecification.first(),
                  null,
                  NO_OP_SUBSCRIPTION_LISTENER,
                  NO_OP_TRACKING_CLOSING_CALLBACK,
                  (offset, message) -> {},
                  Collections.emptyMap(),
                  flowStrategy());
            });
    // the extra is allocated on another client from the same pool
    verify(clientFactory, times(2)).client(any());
    verify(client, times(subscriptionCount))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    ConsumerCoordinatorInfo info = MonitoringTestUtils.extract(coordinator);
    assertThat(info.nodesConnected());
    assertThat(info.consumerCount()).isEqualTo(subscriptionCount);

    // let's make the stream unavailable on the first manager
    metadataListeners.get(0).handle("stream", Constants.RESPONSE_CODE_STREAM_NOT_AVAILABLE);

    Thread.sleep(delayPolicy.delay(0).toMillis() * 5);

    info = MonitoringTestUtils.extract(coordinator);
    assertThat(info.nodesConnected()).hasSize(1);
    assertThat(info.consumerCount()).isEqualTo(subscriptionCount);

    // the MAX consumers must have been re-allocated to the initial client because it's not closed
    // let's add a new subscription to make sure we are still using the second client
    coordinator.subscribe(
        consumer,
        "stream",
        OffsetSpecification.first(),
        null,
        NO_OP_SUBSCRIPTION_LISTENER,
        NO_OP_TRACKING_CLOSING_CALLBACK,
        (offset, message) -> {},
        Collections.emptyMap(),
        flowStrategy());

    // no more client creation
    verify(clientFactory, times(2)).client(any());
    verify(client, times(subscriptionCount + ConsumersCoordinator.MAX_SUBSCRIPTIONS_PER_CLIENT + 1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    info = MonitoringTestUtils.extract(coordinator);
    assertThat(info.nodesConnected()).hasSize(1);
    assertThat(info.consumerCount()).isEqualTo(subscriptionCount + 1);
  }

  @ParameterizedTest
  @MethodSource("disruptionArguments")
  void shouldRestartWhereItLeftOffAfterDisruption(Consumer<ConsumersCoordinatorTest> configurator)
      throws Exception {
    scheduledExecutorService = createScheduledExecutorService();
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    Duration retryDelay = Duration.ofMillis(100);
    when(environment.recoveryBackOffDelayPolicy()).thenReturn(BackOffDelayPolicy.fixed(retryDelay));
    when(environment.topologyUpdateBackOffDelayPolicy())
        .thenReturn(BackOffDelayPolicy.fixed(retryDelay));
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream"))
        .thenReturn(metadata(null, replicas()))
        .thenReturn(metadata(null, emptyList()))
        .thenReturn(metadata(null, replicas()));

    ArgumentCaptor<OffsetSpecification> offsetSpecificationArgumentCaptor =
        ArgumentCaptor.forClass(OffsetSpecification.class);

    when(clientFactory.client(any())).thenReturn(client);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            offsetSpecificationArgumentCaptor.capture(),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(new Client.Response(Constants.RESPONSE_CODE_OK));

    Runnable closingRunnable =
        coordinator.subscribe(
            consumer,
            "stream",
            OffsetSpecification.first(),
            null,
            NO_OP_SUBSCRIPTION_LISTENER,
            NO_OP_TRACKING_CLOSING_CALLBACK,
            (offset, message) -> {},
            Collections.emptyMap(),
            flowStrategy());
    verify(clientFactory, times(1)).client(any());
    verify(client, times(1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));
    assertThat(offsetSpecificationArgumentCaptor.getAllValues())
        .element(0)
        .isEqualTo(OffsetSpecification.first());

    long lastReceivedOffset = 10;
    messageListener.handle(
        subscriptionIdCaptor.getValue(),
        lastReceivedOffset,
        0,
        0,
        null,
        new WrapperMessageBuilder().build());

    configurator.accept(this);

    Thread.sleep(retryDelay.toMillis() * 5);

    verify(client, times(2))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    assertThat(offsetSpecificationArgumentCaptor.getAllValues())
        .element(1)
        .isEqualTo(OffsetSpecification.offset(lastReceivedOffset));

    when(client.unsubscribe(subscriptionIdCaptor.getValue()))
        .thenReturn(new Client.Response(Constants.RESPONSE_CODE_OK));

    closingRunnable.run();
    verify(client, times(1)).unsubscribe(subscriptionIdCaptor.getValue());
  }

  @ParameterizedTest
  @MethodSource("disruptionArguments")
  void shouldReUseInitialOffsetSpecificationAfterDisruptionIfNoMessagesReceived(
      Consumer<ConsumersCoordinatorTest> configurator) throws Exception {
    scheduledExecutorService = createScheduledExecutorService();
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    Duration retryDelay = Duration.ofMillis(100);
    when(environment.recoveryBackOffDelayPolicy()).thenReturn(BackOffDelayPolicy.fixed(retryDelay));
    when(environment.topologyUpdateBackOffDelayPolicy())
        .thenReturn(BackOffDelayPolicy.fixed(retryDelay));
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream"))
        .thenReturn(metadata(null, replicas()))
        .thenReturn(metadata(null, emptyList()))
        .thenReturn(metadata(null, replicas()));

    ArgumentCaptor<OffsetSpecification> offsetSpecificationArgumentCaptor =
        ArgumentCaptor.forClass(OffsetSpecification.class);

    when(clientFactory.client(any())).thenReturn(client);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            offsetSpecificationArgumentCaptor.capture(),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(new Client.Response(Constants.RESPONSE_CODE_OK));

    Runnable closingRunnable =
        coordinator.subscribe(
            consumer,
            "stream",
            OffsetSpecification.next(),
            null,
            NO_OP_SUBSCRIPTION_LISTENER,
            NO_OP_TRACKING_CLOSING_CALLBACK,
            (offset, message) -> {},
            Collections.emptyMap(),
            flowStrategy());
    verify(clientFactory, times(1)).client(any());
    verify(client, times(1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));
    assertThat(offsetSpecificationArgumentCaptor.getAllValues())
        .element(0)
        .isEqualTo(OffsetSpecification.next());

    configurator.accept(this);

    Thread.sleep(retryDelay.toMillis() * 5);

    verify(client, times(2))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    assertThat(offsetSpecificationArgumentCaptor.getAllValues())
        .element(1)
        .isEqualTo(OffsetSpecification.next());

    when(client.unsubscribe(subscriptionIdCaptor.getValue()))
        .thenReturn(new Client.Response(Constants.RESPONSE_CODE_OK));

    closingRunnable.run();
    verify(client, times(1)).unsubscribe(subscriptionIdCaptor.getValue());
  }

  @ParameterizedTest
  @MethodSource("disruptionArguments")
  @SuppressWarnings("unchecked")
  void shouldUseStoredOffsetOnRecovery(Consumer<ConsumersCoordinatorTest> configurator)
      throws Exception {
    scheduledExecutorService = createScheduledExecutorService();
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    Duration retryDelay = Duration.ofMillis(100);
    when(environment.recoveryBackOffDelayPolicy()).thenReturn(BackOffDelayPolicy.fixed(retryDelay));
    when(environment.topologyUpdateBackOffDelayPolicy())
        .thenReturn(BackOffDelayPolicy.fixed(retryDelay));
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream"))
        .thenReturn(metadata(null, replicas()))
        .thenReturn(metadata(null, emptyList()))
        .thenReturn(metadata(null, replicas()));

    when(clientFactory.client(any())).thenReturn(client);

    String consumerName = "consumer-name";
    long lastStoredOffset = 5;
    long lastReceivedOffset = 10;
    when(client.queryOffset(consumerName, "stream"))
        .thenReturn(new QueryOffsetResponse(Constants.RESPONSE_CODE_OK, 0L))
        .thenReturn(new QueryOffsetResponse(Constants.RESPONSE_CODE_OK, lastStoredOffset));

    ArgumentCaptor<OffsetSpecification> offsetSpecificationArgumentCaptor =
        ArgumentCaptor.forClass(OffsetSpecification.class);
    ArgumentCaptor<Map<String, String>> subscriptionPropertiesArgumentCaptor =
        ArgumentCaptor.forClass(Map.class);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            offsetSpecificationArgumentCaptor.capture(),
            anyInt(),
            subscriptionPropertiesArgumentCaptor.capture(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(new Client.Response(Constants.RESPONSE_CODE_OK));

    Runnable closingRunnable =
        coordinator.subscribe(
            consumer,
            "stream",
            null,
            consumerName,
            NO_OP_SUBSCRIPTION_LISTENER,
            NO_OP_TRACKING_CLOSING_CALLBACK,
            (offset, message) -> {},
            Collections.emptyMap(),
            flowStrategy());
    verify(clientFactory, times(1)).client(any());
    verify(client, times(1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));
    assertThat(offsetSpecificationArgumentCaptor.getAllValues())
        .element(0)
        .isEqualTo(OffsetSpecification.next());
    assertThat(subscriptionPropertiesArgumentCaptor.getAllValues())
        .element(0)
        .isEqualTo(Collections.singletonMap("name", "consumer-name"));

    messageListener.handle(
        subscriptionIdCaptor.getValue(),
        lastReceivedOffset,
        0,
        0,
        null,
        new WrapperMessageBuilder().build());

    configurator.accept(this);

    Thread.sleep(retryDelay.toMillis() * 5);

    verify(client, times(2))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    assertThat(offsetSpecificationArgumentCaptor.getAllValues())
        .element(1)
        .isEqualTo(OffsetSpecification.offset(lastStoredOffset + 1))
        .isNotEqualTo(OffsetSpecification.offset(lastReceivedOffset));
    assertThat(subscriptionPropertiesArgumentCaptor.getAllValues())
        .element(1)
        .isEqualTo(Collections.singletonMap("name", "consumer-name"));
    when(client.unsubscribe(subscriptionIdCaptor.getValue()))
        .thenReturn(new Client.Response(Constants.RESPONSE_CODE_OK));

    closingRunnable.run();
    verify(client, times(1)).unsubscribe(subscriptionIdCaptor.getValue());
  }

  @Test
  @SuppressWarnings("unchecked")
  void shouldRetryAssignmentOnRecoveryTimeout() throws Exception {
    scheduledExecutorService = createScheduledExecutorService(2);
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    Duration retryDelay = Duration.ofMillis(100);
    when(environment.recoveryBackOffDelayPolicy()).thenReturn(BackOffDelayPolicy.fixed(retryDelay));
    when(environment.topologyUpdateBackOffDelayPolicy())
        .thenReturn(BackOffDelayPolicy.fixed(retryDelay));
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream-1")).thenReturn(metadata("stream-1", null, replica()));
    when(locator.metadata("stream-2")).thenReturn(metadata("stream-2", null, replica()));

    when(clientFactory.client(any())).thenReturn(client);

    String consumerName = "consumer-name";
    when(client.queryOffset(consumerName, "stream-1"))
        .thenReturn(new QueryOffsetResponse(Constants.RESPONSE_CODE_OK, 0L));
    when(client.queryOffset(consumerName, "stream-2"))
        .thenReturn(new QueryOffsetResponse(Constants.RESPONSE_CODE_OK, 0L)) // first subscription
        .thenThrow(new TimeoutStreamException("")) // on recovery
        .thenThrow(new TimeoutStreamException("")) // on recovery, retry
        .thenThrow(new TimeoutStreamException("")) // on recovery, retry
        .thenReturn(new QueryOffsetResponse(Constants.RESPONSE_CODE_OK, 0L));

    AtomicInteger subscriptionCount = new AtomicInteger(0);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenAnswer(
            a -> {
              subscriptionCount.incrementAndGet();
              return new Client.Response(Constants.RESPONSE_CODE_OK);
            });

    coordinator.subscribe(
        consumer,
        "stream-1",
        null,
        consumerName,
        NO_OP_SUBSCRIPTION_LISTENER,
        NO_OP_TRACKING_CLOSING_CALLBACK,
        (offset, message) -> {},
        Collections.emptyMap(),
        flowStrategy());
    verify(clientFactory, times(1)).client(any());
    verify(client, times(1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    coordinator.subscribe(
        consumer,
        "stream-2",
        null,
        consumerName,
        NO_OP_SUBSCRIPTION_LISTENER,
        NO_OP_TRACKING_CLOSING_CALLBACK,
        (offset, message) -> {},
        Collections.emptyMap(),
        flowStrategy());
    verify(clientFactory, times(1)).client(any());
    verify(client, times(1 + 1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    this.shutdownListener.handle(
        new Client.ShutdownContext(Client.ShutdownContext.ShutdownReason.UNKNOWN));

    waitAtMost(() -> subscriptionCount.get() == (1 + 1) * 2);

    verify(locator, times(2)).metadata("stream-1");
    verify(client, times(2)).queryOffset(consumerName, "stream-1");
    // for stream-2, the offset query on recovery timed out, so more calls...
    verify(locator, times(3)).metadata("stream-2");
    verify(client, times(1 + 3 + 1))
        .queryOffset(
            consumerName, "stream-2"); // subscription call, times out 3 times, retry that succeeds
  }

  @Test
  @SuppressWarnings("unchecked")
  void shouldRetryAssignmentOnRecoveryStreamNotAvailableFailure() throws Exception {
    scheduledExecutorService = createScheduledExecutorService(2);
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    Duration retryDelay = Duration.ofMillis(100);
    when(environment.recoveryBackOffDelayPolicy()).thenReturn(BackOffDelayPolicy.fixed(retryDelay));
    when(environment.topologyUpdateBackOffDelayPolicy())
        .thenReturn(BackOffDelayPolicy.fixed(retryDelay));
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream")).thenReturn(metadata("stream", null, replicas()));

    when(clientFactory.client(any())).thenReturn(client);

    AtomicInteger subscriptionCount = new AtomicInteger(0);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenAnswer(
            invocation -> {
              subscriptionCount.incrementAndGet();
              return responseOk();
            })
        .thenAnswer(
            invocation -> {
              subscriptionCount.incrementAndGet();
              return new Response(Constants.RESPONSE_CODE_STREAM_NOT_AVAILABLE);
            })
        .thenAnswer(
            invocation -> {
              subscriptionCount.incrementAndGet();
              return responseOk();
            });

    coordinator.subscribe(
        consumer,
        "stream",
        null,
        null,
        NO_OP_SUBSCRIPTION_LISTENER,
        NO_OP_TRACKING_CLOSING_CALLBACK,
        (offset, message) -> {},
        Collections.emptyMap(),
        flowStrategy());
    verify(clientFactory, times(1)).client(any());
    verify(client, times(1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    this.shutdownListener.handle(
        new Client.ShutdownContext(Client.ShutdownContext.ShutdownReason.UNKNOWN));

    waitAtMost(() -> subscriptionCount.get() == 1 + 1 + 1);

    verify(locator, times(3)).metadata("stream");
  }

  @Test
  void shouldAvoidSuspectNodeWhenPickingBrokerAfterConnectionFailure() throws Exception {
    scheduledExecutorService = createScheduledExecutorService(2);
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    Duration retryDelay = Duration.ofMillis(100);
    when(environment.recoveryBackOffDelayPolicy()).thenReturn(BackOffDelayPolicy.fixed(retryDelay));
    when(environment.topologyUpdateBackOffDelayPolicy())
        .thenReturn(BackOffDelayPolicy.fixed(retryDelay));
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream")).thenReturn(metadata("stream", null, replicas()));

    // deterministic: always pick the first candidate, so which node ends up used is decided
    // entirely by deprioritizeSuspects, not by chance
    Function<List<Client.Broker>, Client.Broker> picker = candidates -> candidates.get(0);
    ConsumersCoordinator c =
        new ConsumersCoordinator(
            environment,
            ConsumersCoordinator.MAX_SUBSCRIPTIONS_PER_CLIENT,
            type -> "consumer-connection",
            clientFactory,
            false,
            picker,
            null);

    ArgumentCaptor<Utils.ClientFactoryContext> contextCaptor =
        ArgumentCaptor.forClass(Utils.ClientFactoryContext.class);
    when(clientFactory.client(contextCaptor.capture())).thenReturn(client);

    AtomicInteger subscriptionCount = new AtomicInteger(0);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenAnswer(
            invocation -> {
              // initial subscription, to the first candidate (replica1)
              subscriptionCount.incrementAndGet();
              return responseOk();
            })
        .thenAnswer(
            invocation -> {
              // first recovery attempt: replica1 is not suspect yet, picked again, fails
              subscriptionCount.incrementAndGet();
              return new Response(Constants.RESPONSE_CODE_STREAM_NOT_AVAILABLE);
            })
        .thenAnswer(
            invocation -> {
              // second recovery attempt: replica1 is now suspect, replica2 gets picked instead
              subscriptionCount.incrementAndGet();
              return responseOk();
            });

    c.subscribe(
        consumer,
        "stream",
        null,
        null,
        NO_OP_SUBSCRIPTION_LISTENER,
        NO_OP_TRACKING_CLOSING_CALLBACK,
        (offset, message) -> {},
        Collections.emptyMap(),
        flowStrategy());

    this.shutdownListener.handle(
        new Client.ShutdownContext(Client.ShutdownContext.ShutdownReason.UNKNOWN));

    waitAtMost(() -> subscriptionCount.get() == 1 + 1 + 1);

    List<String> targets =
        contextCaptor.getAllValues().stream()
            .map(Utils.ClientFactoryContext::targetKey)
            .collect(toList());
    assertThat(targets)
        .containsExactly(
            Utils.keyForNode(replicas().get(0)),
            Utils.keyForNode(replicas().get(0)),
            Utils.keyForNode(replicas().get(1)));

    c.close();
  }

  @Test
  void watchdogShouldReDispatchASubscriptionStuckInRecoveringPastTheThreshold() throws Exception {
    scheduledExecutorService = createScheduledExecutorService(2);
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    // a long fixed delay: the natural retry must not fire on its own during this test, so any
    // further progress can only come from the watchdog
    when(environment.recoveryBackOffDelayPolicy())
        .thenReturn(BackOffDelayPolicy.fixed(Duration.ofMinutes(10)));
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream")).thenReturn(metadata("stream", null, replicas()));
    when(clientFactory.client(any())).thenReturn(client);

    AtomicInteger subscriptionCount = new AtomicInteger(0);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenAnswer(
            invocation -> {
              // initial subscription
              subscriptionCount.incrementAndGet();
              return responseOk();
            })
        .thenAnswer(
            invocation -> {
              // this recovery attempt fails and its retry is scheduled 10 minutes out: the
              // subscription is now "stuck" in RECOVERING for the purposes of this test
              subscriptionCount.incrementAndGet();
              return new Response(Constants.RESPONSE_CODE_STREAM_NOT_AVAILABLE);
            })
        .thenAnswer(
            invocation -> {
              // the second watchdog-triggered attempt succeeds
              subscriptionCount.incrementAndGet();
              return responseOk();
            });

    coordinator.subscribe(
        consumer,
        "stream",
        null,
        null,
        NO_OP_SUBSCRIPTION_LISTENER,
        NO_OP_TRACKING_CLOSING_CALLBACK,
        (offset, message) -> {},
        Collections.emptyMap(),
        flowStrategy());

    this.shutdownListener.handle(
        new Client.ShutdownContext(Client.ShutdownContext.ShutdownReason.UNKNOWN));

    // the episode's own first attempt is scheduled 10 minutes out, so bring that forward too.
    // ageWatchdogClocksBy() runs on the event loop, which makes it a barrier for the transition
    // the shutdown listener posted
    coordinator.ageWatchdogClocksBy(Duration.ofMinutes(10).plusSeconds(121));
    coordinator.watchdogTick();

    waitAtMost(() -> subscriptionCount.get() == 1 + 1);

    // the failed attempt is now waiting on its 10-minute backoff; bring it forward past both that
    // delay and the stuck threshold, then tick the watchdog directly, instead of waiting either out
    coordinator.ageWatchdogClocksBy(Duration.ofMinutes(10).plusSeconds(121));
    coordinator.watchdogTick();

    waitAtMost(() -> subscriptionCount.get() == 1 + 1 + 1);
  }

  @Test
  void watchdogShouldNotCutShortAPendingBackOffDelay() throws Exception {
    scheduledExecutorService = createScheduledExecutorService(2);
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    // longer than the watchdog's stuck threshold, so the two could conflict
    when(environment.recoveryBackOffDelayPolicy())
        .thenReturn(BackOffDelayPolicy.fixed(Duration.ofMinutes(10)));
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream")).thenReturn(metadata("stream", null, replicas()));
    when(clientFactory.client(any())).thenReturn(client);

    AtomicInteger subscriptionCount = new AtomicInteger(0);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenAnswer(
            invocation -> {
              subscriptionCount.incrementAndGet();
              return responseOk();
            })
        .thenAnswer(
            invocation -> {
              // this recovery attempt fails, so its retry is scheduled 10 minutes out
              subscriptionCount.incrementAndGet();
              return new Response(Constants.RESPONSE_CODE_STREAM_NOT_AVAILABLE);
            })
        .thenAnswer(
            invocation -> {
              subscriptionCount.incrementAndGet();
              return responseOk();
            });

    subscribe("stream");

    this.shutdownListener.handle(
        new Client.ShutdownContext(Client.ShutdownContext.ShutdownReason.UNKNOWN));

    // the episode's first attempt waits out the policy's first delay, so bring that forward to get
    // the subscription into the state this test is about: an attempt that failed and is now
    // waiting on its retry
    coordinator.ageWatchdogClocksBy(Duration.ofMinutes(10).plusSeconds(121));
    coordinator.watchdogTick();

    waitAtMost(() -> subscriptionCount.get() == 1 + 1);

    // past the stuck threshold, but nowhere near the end of the 10-minute delay the subscription
    // is still waiting out: it is waiting by design, not stuck
    coordinator.ageWatchdogClocksBy(Duration.ofSeconds(121));
    coordinator.watchdogTick();

    verify(client, after(300).times(2))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));
  }

  @Test
  void firstRecoveryAttemptShouldWaitThePolicyInitialDelay() throws Exception {
    scheduledExecutorService = createScheduledExecutorService(2);
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    // an initial delay much longer than the delay between retries, so which of the two applies to
    // the first attempt of a recovery episode is observable
    when(environment.recoveryBackOffDelayPolicy())
        .thenReturn(fixedWithInitialDelay(ms(1000), ms(10)));
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream")).thenReturn(metadata("stream", null, replicas()));
    when(clientFactory.client(any())).thenReturn(client);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(responseOk());

    subscribe("stream");

    this.shutdownListener.handle(
        new Client.ShutdownContext(Client.ShutdownContext.ShutdownReason.UNKNOWN));

    // still only the initial subscription: the recovery attempt is waiting out delay(0), the
    // policy's grace before reacting at all, and not delay(1)
    verify(client, after(300).times(1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));
    verify(client, timeout(TIMEOUT_MS).times(2))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));
  }

  @Test
  void recoveryShouldRetryWhenMetadataAccessIsRefused() throws Exception {
    scheduledExecutorService = createScheduledExecutorService(2);
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    when(environment.recoveryBackOffDelayPolicy()).thenReturn(BackOffDelayPolicy.fixed(ms(50)));
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream"))
        .thenReturn(metadata("stream", null, replicas()))
        .thenReturn(metadata("stream", null, null, Constants.RESPONSE_CODE_ACCESS_REFUSED))
        .thenReturn(metadata("stream", null, replicas()));
    when(clientFactory.client(any())).thenReturn(client);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(responseOk());

    subscribe("stream");
    this.shutdownListener.handle(
        new Client.ShutdownContext(Client.ShutdownContext.ShutdownReason.UNKNOWN));

    verify(client, timeout(TIMEOUT_MS).times(2))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));
    verify(locator, times(3)).metadata("stream");
    verify(consumer, never()).closeAfterStreamDeletion();
  }

  @Test
  void aSupersededAttemptShouldNotTouchTheBroker() throws Exception {
    scheduledExecutorService = createScheduledExecutorService(2);
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    // long enough that the parked attempt is still waiting when it gets superseded
    Duration parkedDelay = Duration.ofSeconds(2);
    when(environment.recoveryBackOffDelayPolicy())
        .thenReturn(fixedWithInitialDelay(ms(50), parkedDelay));
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream"))
        .thenReturn(metadata("stream", null, replicas()))
        .thenThrow(new IllegalStateException("no metadata for this attempt"))
        .thenReturn(metadata("stream", null, replicas()));
    when(clientFactory.client(any())).thenReturn(client);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(responseOk());

    subscribe("stream");

    this.shutdownListener.handle(
        new Client.ShutdownContext(Client.ShutdownContext.ShutdownReason.UNKNOWN));

    // the episode's first attempt fails its candidate lookup and parks
    verify(locator, timeout(TIMEOUT_MS).times(2)).metadata("stream");

    // the watchdog starts a fresh attempt, which succeeds and leaves the parked one stale
    coordinator.ageWatchdogClocksBy(parkedDelay.plusSeconds(121));
    coordinator.watchdogTick();
    verify(client, timeout(TIMEOUT_MS).times(2))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    // the parked attempt fires once its delay is up: it must not look up a candidate, and above
    // all must not subscribe, since the broker would deliver to it until the release lands and the
    // application would see those messages twice
    verify(locator, after(parkedDelay.toMillis() + 500).times(3)).metadata("stream");
    verify(client, times(2))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));
  }

  @Test
  void staleAttemptLandingLastShouldNotOrphanTheCurrentSubscription() throws Exception {
    scheduledExecutorService = createScheduledExecutorService(2);
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    when(environment.recoveryBackOffDelayPolicy())
        .thenReturn(fixedWithInitialDelay(ms(50), Duration.ofMinutes(10)));
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream")).thenReturn(metadata(null, replica()));
    when(client.subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(responseOk());
    Client client2 = mockClient(new AtomicBoolean(true));
    CountDownLatch staleSubscribeStarted = new CountDownLatch(1);
    CountDownLatch releaseStaleSubscribe = new CountDownLatch(1);
    holdFirstSubscribe(client2, staleSubscribeStarted, releaseStaleSubscribe);
    when(clientFactory.client(any())).thenReturn(client, client2);

    Runnable closing = subscribe(consumer, "stream", (offset, message) -> {});
    shutdownListener.handle(
        new Client.ShutdownContext(Client.ShutdownContext.ShutdownReason.UNKNOWN));
    assertThat(staleSubscribeStarted.await(10, TimeUnit.SECONDS)).isTrue();

    // the watchdog supersedes the attempt held in its subscription, the new attempt completes
    coordinator.ageWatchdogClocksBy(Duration.ofMinutes(10).plusSeconds(121));
    coordinator.watchdogTick();
    verify(consumer, timeout(TIMEOUT_MS).times(2)).markOpen();

    releaseStaleSubscribe.countDown();

    ArgumentCaptor<Byte> subscribedIds = ArgumentCaptor.forClass(Byte.class);
    verify(client2, times(2))
        .subscribe(
            subscribedIds.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));
    byte staleId = subscribedIds.getAllValues().get(0);
    byte currentId = subscribedIds.getAllValues().get(1);
    verify(client2, timeout(TIMEOUT_MS)).unsubscribe(staleId);
    verify(client2, after(300).never()).unsubscribe(currentId);

    closing.run();
    verify(client2, timeout(TIMEOUT_MS)).unsubscribe(currentId);
  }

  @Test
  void staleReservationOnADyingConnectionShouldNotRecoverAHealthySubscription() throws Exception {
    scheduledExecutorService = createScheduledExecutorService(2);
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    when(environment.recoveryBackOffDelayPolicy())
        .thenReturn(fixedWithInitialDelay(ms(50), Duration.ofMinutes(10)));
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream")).thenReturn(metadata(null, replica()));
    when(client.subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(responseOk());
    AtomicBoolean client2Open = new AtomicBoolean(true);
    Client client2 = mockClient(client2Open);
    Client client3 = mockClient(new AtomicBoolean(true));
    CountDownLatch staleSubscribeStarted = new CountDownLatch(1);
    CountDownLatch releaseStaleSubscribe = new CountDownLatch(1);
    holdFirstSubscribe(client2, staleSubscribeStarted, releaseStaleSubscribe);
    when(clientFactory.client(any())).thenReturn(client, client2, client3);
    // one subscription per connection, so the two attempts land on different connections
    coordinator.close();
    coordinator =
        new ConsumersCoordinator(
            environment,
            1,
            type -> "consumer-connection",
            clientFactory,
            false,
            brokerPicker(),
            null);

    Runnable closing = subscribe(consumer, "stream", (offset, message) -> {});
    shutdownListener.handle(
        new Client.ShutdownContext(Client.ShutdownContext.ShutdownReason.UNKNOWN));
    assertThat(staleSubscribeStarted.await(10, TimeUnit.SECONDS)).isTrue();
    Client.ShutdownListener staleConnectionListener = shutdownListener;

    coordinator.ageWatchdogClocksBy(Duration.ofMinutes(10).plusSeconds(121));
    coordinator.watchdogTick();
    verify(consumer, timeout(TIMEOUT_MS).times(2)).markOpen();

    try {
      // the connection the stale attempt is held on dies
      client2Open.set(false);
      staleConnectionListener.handle(
          new Client.ShutdownContext(Client.ShutdownContext.ShutdownReason.UNKNOWN));
      // barriers: the listener's loop task, then the events it posted, have run
      coordinator.managerCount();
      coordinator.managerCount();
    } finally {
      releaseStaleSubscribe.countDown();
    }

    // only the disruption of the initial connection
    verify(consumer, after(300).times(1)).markRecovering();
    verify(client3, times(1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));
    closing.run();
    verify(client3, timeout(TIMEOUT_MS)).unsubscribe(anyByte());
  }

  @Test
  void consumerClosedDuringItsRecoveryAssignmentShouldBeUnsubscribed() throws Exception {
    scheduledExecutorService = createScheduledExecutorService(2);
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    when(environment.recoveryBackOffDelayPolicy())
        .thenReturn(fixedWithInitialDelay(ms(50), ms(50)));
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream")).thenReturn(metadata(null, replica()));
    when(client.subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(responseOk());
    Client client2 = mockClient(new AtomicBoolean(true));
    CountDownLatch subscribeStarted = new CountDownLatch(1);
    CountDownLatch releaseSubscribe = new CountDownLatch(1);
    holdFirstSubscribe(client2, subscribeStarted, releaseSubscribe);
    when(clientFactory.client(any())).thenReturn(client, client2);

    Runnable closing = subscribe(consumer, "stream", (offset, message) -> {});
    shutdownListener.handle(
        new Client.ShutdownContext(Client.ShutdownContext.ShutdownReason.UNKNOWN));
    assertThat(subscribeStarted.await(10, TimeUnit.SECONDS)).isTrue();

    try {
      closing.run();
      // nothing to release yet, the attempt has not subscribed
      verify(client2, after(300).never()).unsubscribe(anyByte());
    } finally {
      releaseSubscribe.countDown();
    }

    ArgumentCaptor<Byte> subscribedId = ArgumentCaptor.forClass(Byte.class);
    verify(client2)
        .subscribe(
            subscribedId.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));
    verify(client2, timeout(TIMEOUT_MS)).unsubscribe(subscribedId.getValue());
  }

  // the first subscribe on the connection blocks until released
  private static void holdFirstSubscribe(
      Client c, CountDownLatch subscribeStarted, CountDownLatch releaseSubscribe) {
    AtomicBoolean first = new AtomicBoolean(true);
    when(c.subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .then(
            invocation -> {
              if (first.getAndSet(false)) {
                subscribeStarted.countDown();
                releaseSubscribe.await(10, TimeUnit.SECONDS);
              }
              return responseOk();
            });
  }

  @Test
  void aFailingCandidateLookupShouldNotHoldARecoveryThread() throws Exception {
    scheduledExecutorService = createScheduledExecutorService(2);
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    when(environment.recoveryBackOffDelayPolicy()).thenReturn(BackOffDelayPolicy.fixed(ms(50)));
    when(consumer.isOpen()).thenReturn(true);

    // more than the recovery pool can ever have threads (max(2, min(4, processors))), so the test
    // does not need to know that number
    int stuckCount = 8;
    AtomicInteger stuckStreamLookups = new AtomicInteger();
    when(locator.metadata("stuck"))
        .thenAnswer(
            invocation -> {
              // answers the initial subscriptions, then never again
              if (stuckStreamLookups.incrementAndGet() <= stuckCount) {
                return metadata("stuck", null, replica());
              }
              throw new IllegalStateException("no node available to consume from 'stuck'");
            });
    when(locator.metadata("healthy")).thenReturn(metadata("healthy", null, replica()));
    when(clientFactory.client(any())).thenReturn(client);

    AtomicInteger healthySubscriptions = new AtomicInteger();
    when(client.subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenAnswer(
            invocation -> {
              if ("healthy".equals(invocation.getArgument(1))) {
                healthySubscriptions.incrementAndGet();
              }
              return responseOk();
            });

    for (int i = 0; i < stuckCount; i++) {
      subscribe("stuck");
    }
    // last, so the shutdown listener dispatches its recovery behind all the stuck ones
    subscribe("healthy");
    assertThat(healthySubscriptions.get()).isEqualTo(1);

    this.shutdownListener.handle(
        new Client.ShutdownContext(Client.ShutdownContext.ShutdownReason.UNKNOWN));

    // the subscriptions on 'stuck' now fail their candidate lookup on every attempt. If a failing
    // lookup retried in place instead of parking, they would own every recovery thread and this
    // would never get to run
    waitAtMost(() -> healthySubscriptions.get() == 2);
  }

  @Test
  void parkedSubscriptionShouldRecoverWithASingleLookupPerAttempt() throws Exception {
    scheduledExecutorService = createScheduledExecutorService();
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    when(environment.recoveryBackOffDelayPolicy()).thenReturn(BackOffDelayPolicy.fixed(ms(50)));
    when(consumer.isOpen()).thenReturn(true);
    int failedLookups = 3;
    when(locator.metadata("stream"))
        .thenReturn(metadata("stream", null, replicas()))
        .thenThrow(
            new IllegalStateException(), new IllegalStateException(), new IllegalStateException())
        .thenReturn(metadata("stream", null, replicas()));
    when(clientFactory.client(any())).thenReturn(client);

    AtomicInteger subscriptionCount = new AtomicInteger();
    when(client.subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenAnswer(
            invocation -> {
              subscriptionCount.incrementAndGet();
              return responseOk();
            });

    subscribe("stream");

    this.shutdownListener.handle(
        new Client.ShutdownContext(Client.ShutdownContext.ShutdownReason.UNKNOWN));

    waitAtMost(() -> subscriptionCount.get() == 2);

    // exactly one lookup per attempt: the initial subscription, one per parked attempt, and the
    // one that finds the stream back
    verify(locator, times(1 + failedLookups + 1)).metadata("stream");
  }

  @Test
  void parkedSubscriptionShouldBeClosedWhenStreamTurnsOutToBeDeleted() throws Exception {
    scheduledExecutorService = createScheduledExecutorService();
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    when(environment.recoveryBackOffDelayPolicy()).thenReturn(BackOffDelayPolicy.fixed(ms(50)));
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream"))
        .thenReturn(metadata("stream", null, replicas()))
        .thenThrow(new IllegalStateException(), new IllegalStateException())
        .thenReturn(metadata("stream", null, null, Constants.RESPONSE_CODE_STREAM_DOES_NOT_EXIST));
    when(clientFactory.client(any())).thenReturn(client);
    when(client.subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(responseOk());

    subscribe("stream");

    this.shutdownListener.handle(
        new Client.ShutdownContext(Client.ShutdownContext.ShutdownReason.UNKNOWN));

    // parking keeps re-querying, so a stream that turns out to be gone still ends the subscription
    verify(consumer, timeout(TIMEOUT_MS).times(1)).closeAfterStreamDeletion();
  }

  @Test
  void successfulRecoveryShouldResetTheRetryTimeoutBudget() throws Exception {
    scheduledExecutorService = createScheduledExecutorService(2);
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    // a policy with a retry timeout, so it gives up once the attempt count passes its limit
    // ((200 - 50) / 50 + 1 == 4)
    when(environment.recoveryBackOffDelayPolicy())
        .thenReturn(fixedWithInitialDelay(ms(50), ms(50), ms(200)));
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream")).thenReturn(metadata("stream", null, replicas()));
    when(clientFactory.client(any())).thenReturn(client);

    AtomicInteger subscriptionCount = new AtomicInteger();
    AtomicBoolean failNextSubscribe = new AtomicBoolean(false);
    when(client.subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenAnswer(
            invocation -> {
              if (failNextSubscribe.compareAndSet(true, false)) {
                return new Response(Constants.RESPONSE_CODE_STREAM_NOT_AVAILABLE);
              }
              subscriptionCount.incrementAndGet();
              return responseOk();
            });

    subscribe("stream");
    assertThat(subscriptionCount.get()).isEqualTo(1);

    int cleanRecoveries = 4;
    for (int i = 0; i < cleanRecoveries; i++) {
      this.shutdownListener.handle(
          new Client.ShutdownContext(Client.ShutdownContext.ShutdownReason.UNKNOWN));
      int expected = i + 2;
      waitAtMost(() -> subscriptionCount.get() == expected);
    }

    // one more disruption, this time with a failed attempt, so the back-off policy is consulted.
    // Without a reset on success the attempt count would already be past the policy's limit and
    // the consumer would be closed instead of recovering
    failNextSubscribe.set(true);
    this.shutdownListener.handle(
        new Client.ShutdownContext(Client.ShutdownContext.ShutdownReason.UNKNOWN));

    waitAtMost(() -> subscriptionCount.get() == cleanRecoveries + 2);
    verify(consumer, never()).closeAfterStreamDeletion();
  }

  @Test
  void successfulRecoveryShouldResetTheForceReplicaFallbackBudget() throws Exception {
    scheduledExecutorService = createScheduledExecutorService(2);
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    when(environment.recoveryBackOffDelayPolicy()).thenReturn(BackOffDelayPolicy.fixed(ms(50)));
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream"))
        .thenReturn(metadata(leader(), replica()))
        // no replica from now on, so every forced-replica lookup fails
        .thenReturn(metadata(leader(), emptyList()));
    when(clientFactory.client(any())).thenReturn(client);

    coordinator =
        new ConsumersCoordinator(
            environment,
            MAX_SUBSCRIPTIONS_PER_CLIENT,
            type -> "consumer-connection",
            clientFactory,
            true,
            brokerPicker(),
            null);

    AtomicInteger subscriptionCount = new AtomicInteger();
    when(client.subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenAnswer(
            invocation -> {
              subscriptionCount.incrementAndGet();
              return responseOk();
            });

    subscribe("stream");

    // one lookup per parked attempt: the forced-replica ones, then the one accepting the leader
    int perEpisode = ConsumersCoordinator.MAX_ATTEMPT_BEFORE_FALLING_BACK_TO_LEADER + 1;

    this.shutdownListener.handle(
        new Client.ShutdownContext(Client.ShutdownContext.ShutdownReason.UNKNOWN));
    waitAtMost(() -> subscriptionCount.get() == 2);
    verify(locator, times(1 + perEpisode)).metadata("stream");

    // the budget starts over, otherwise this episode would accept the leader right away
    this.shutdownListener.handle(
        new Client.ShutdownContext(Client.ShutdownContext.ShutdownReason.UNKNOWN));
    waitAtMost(() -> subscriptionCount.get() == 3);
    verify(locator, times(1 + perEpisode * 2)).metadata("stream");
  }

  private void subscribe(String stream) {
    coordinator.subscribe(
        consumer,
        stream,
        null,
        null,
        NO_OP_SUBSCRIPTION_LISTENER,
        NO_OP_TRACKING_CLOSING_CALLBACK,
        (offset, message) -> {},
        Collections.emptyMap(),
        flowStrategy());
  }

  @Test
  @SuppressWarnings("unchecked")
  void shouldRetryAssignmentOnRecoveryCandidateLookupFailure() throws Exception {
    scheduledExecutorService = createScheduledExecutorService();
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    Duration retryDelay = Duration.ofMillis(100);
    when(environment.recoveryBackOffDelayPolicy()).thenReturn(BackOffDelayPolicy.fixed(retryDelay));
    when(environment.topologyUpdateBackOffDelayPolicy())
        .thenReturn(BackOffDelayPolicy.fixed(retryDelay));
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream"))
        .thenReturn(metadata("stream", null, replicas()))
        .thenReturn(metadata("stream", null, replicas()))
        .thenReturn(metadata("stream", null, null))
        .thenReturn(metadata("stream", null, replicas()));

    when(clientFactory.client(any())).thenReturn(client);

    AtomicInteger subscriptionCount = new AtomicInteger(0);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenAnswer(
            invocation -> {
              // first subscription
              subscriptionCount.incrementAndGet();
              return responseOk();
            })
        .thenAnswer(
            invocation -> {
              // on recovery, subscription fails, to trigger candidate lookup
              subscriptionCount.incrementAndGet();
              return new Response(Constants.RESPONSE_CODE_STREAM_NOT_AVAILABLE);
            })
        .thenAnswer(
            invocation -> {
              subscriptionCount.incrementAndGet();
              return responseOk();
            });

    coordinator.subscribe(
        consumer,
        "stream",
        null,
        null,
        NO_OP_SUBSCRIPTION_LISTENER,
        NO_OP_TRACKING_CLOSING_CALLBACK,
        (offset, message) -> {},
        Collections.emptyMap(),
        flowStrategy());
    verify(clientFactory, times(1)).client(any());
    verify(client, times(1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    this.shutdownListener.handle(
        new Client.ShutdownContext(Client.ShutdownContext.ShutdownReason.UNKNOWN));

    waitAtMost(() -> subscriptionCount.get() == 1 + 1 + 1);

    verify(locator, times(4)).metadata("stream");
  }

  @Test
  @SuppressWarnings("unchecked")
  void shouldRetryAssignmentOnRecoveryConnectionTimeout() throws Exception {
    scheduledExecutorService = createScheduledExecutorService(2);
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    Duration retryDelay = Duration.ofMillis(100);
    when(environment.recoveryBackOffDelayPolicy()).thenReturn(BackOffDelayPolicy.fixed(retryDelay));
    when(environment.topologyUpdateBackOffDelayPolicy())
        .thenReturn(BackOffDelayPolicy.fixed(retryDelay));
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream")).thenReturn(metadata("stream", null, replicas()));

    when(clientFactory.client(any()))
        .thenReturn(client)
        .thenThrow(new TimeoutStreamException("", new ConnectTimeoutException()))
        .thenReturn(client);

    AtomicInteger subscriptionCount = new AtomicInteger(0);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenAnswer(
            invocation -> {
              subscriptionCount.incrementAndGet();
              return responseOk();
            });

    coordinator.subscribe(
        consumer,
        "stream",
        null,
        null,
        NO_OP_SUBSCRIPTION_LISTENER,
        NO_OP_TRACKING_CLOSING_CALLBACK,
        (offset, message) -> {},
        Collections.emptyMap(),
        flowStrategy());
    verify(clientFactory, times(1)).client(any());
    verify(client, times(1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    this.shutdownListener.handle(
        new Client.ShutdownContext(Client.ShutdownContext.ShutdownReason.UNKNOWN));

    waitAtMost(() -> subscriptionCount.get() == 1 + 1);

    verify(locator, times(3)).metadata("stream");
  }

  @Test
  void subscribeUnsubscribeInDifferentThreadsShouldNotDeadlock() {
    when(locator.metadata("stream")).thenReturn(metadata(null, replicas()));

    when(clientFactory.client(any())).thenReturn(client);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(new Client.Response(Constants.RESPONSE_CODE_OK));
    when(client.unsubscribe(anyByte())).thenReturn(new Client.Response(Constants.RESPONSE_CODE_OK));

    ExecutorService executorService = Executors.newFixedThreadPool(2);

    try {
      Runnable subUnsub =
          () -> {
            Runnable closingRunnable =
                coordinator.subscribe(
                    consumer,
                    "stream",
                    OffsetSpecification.first(),
                    null,
                    NO_OP_SUBSCRIPTION_LISTENER,
                    NO_OP_TRACKING_CLOSING_CALLBACK,
                    (offset, message) -> {},
                    Collections.emptyMap(),
                    flowStrategy());

            closingRunnable.run();
          };
      CountDownLatch latch = new CountDownLatch(2);
      executorService.submit(
          () -> {
            int count = 0;
            while (count++ < 10) {
              subUnsub.run();
            }
            latch.countDown();
          });
      executorService.submit(
          () -> {
            int count = 0;
            while (count++ < 10) {
              subUnsub.run();
            }
            latch.countDown();
          });

      assertThat(latchAssert(latch)).completes();
    } finally {
      executorService.shutdownNow();
    }
  }

  @Test
  void consumerShouldBeCreatedProperlyIfManagerClientIsRetried() {
    scheduledExecutorService = createScheduledExecutorService();
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    Duration retryDelay = Duration.ofMillis(100);
    when(environment.recoveryBackOffDelayPolicy()).thenReturn(BackOffDelayPolicy.fixed(retryDelay));
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream")).thenReturn(metadata(null, replica()));

    when(clientFactory.client(any()))
        .thenAnswer(
            (Answer<Client>)
                invocationOnMock -> {
                  // simulates the client is not the good one (e.g. because of load balancer),
                  // so the connection is closed (hence the call to the shutdown listener)
                  shutdownListener.handle(
                      new Client.ShutdownContext(
                          Client.ShutdownContext.ShutdownReason.CLIENT_CLOSE));
                  // and a client is returned
                  return client;
                });

    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(new Client.Response(Constants.RESPONSE_CODE_OK));

    AtomicInteger messageHandlerCalls = new AtomicInteger();
    Runnable closingRunnable =
        coordinator.subscribe(
            consumer,
            "stream",
            OffsetSpecification.first(),
            null,
            NO_OP_SUBSCRIPTION_LISTENER,
            NO_OP_TRACKING_CLOSING_CALLBACK,
            (offset, message) -> messageHandlerCalls.incrementAndGet(),
            Collections.emptyMap(),
            flowStrategy());
    verify(clientFactory, times(1)).client(any());
    verify(client, times(1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    assertThat(messageHandlerCalls.get()).isEqualTo(0);
    messageListener.handle(
        subscriptionIdCaptor.getAllValues().get(0),
        1,
        0,
        0,
        null,
        new WrapperMessageBuilder().build());
    assertThat(messageHandlerCalls.get()).isEqualTo(1);

    when(client.unsubscribe(subscriptionIdCaptor.getValue()))
        .thenReturn(new Client.Response(Constants.RESPONSE_CODE_OK));

    closingRunnable.run();
    verify(client, times(1)).unsubscribe(subscriptionIdCaptor.getValue());

    messageListener.handle(
        subscriptionIdCaptor.getValue(), 0, 0, 0, null, new WrapperMessageBuilder().build());
    assertThat(messageHandlerCalls.get()).isEqualTo(1);
  }

  @Test
  void shouldRetryUntilReplicaIsAvailableWhenForceReplicaIsOn() throws Exception {
    scheduledExecutorService = createScheduledExecutorService();
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    Duration retryDelay = Duration.ofMillis(100);
    when(environment.recoveryBackOffDelayPolicy()).thenReturn(BackOffDelayPolicy.fixed(retryDelay));
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream"))
        .thenReturn(metadata(leader(), replica()))
        .thenReturn(metadata(leader(), emptyList()));

    when(clientFactory.client(any())).thenReturn(client);
    AtomicInteger subscriptionCount = new AtomicInteger(0);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenAnswer(
            invocation -> {
              subscriptionCount.incrementAndGet();
              return new Client.Response(Constants.RESPONSE_CODE_OK);
            });

    coordinator =
        new ConsumersCoordinator(
            environment,
            ConsumersCoordinator.MAX_SUBSCRIPTIONS_PER_CLIENT,
            type -> "consumer-connection",
            clientFactory,
            true,
            brokerPicker(),
            null);

    AtomicInteger messageHandlerCalls = new AtomicInteger();
    Runnable closingRunnable =
        coordinator.subscribe(
            consumer,
            "stream",
            OffsetSpecification.first(),
            null,
            NO_OP_SUBSCRIPTION_LISTENER,
            NO_OP_TRACKING_CLOSING_CALLBACK,
            (offset, message) -> messageHandlerCalls.incrementAndGet(),
            Collections.emptyMap(),
            flowStrategy());
    verify(clientFactory, times(1)).client(any());
    verify(client, times(1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    assertThat(messageHandlerCalls.get()).isEqualTo(0);
    messageListener.handle(
        subscriptionIdCaptor.getAllValues().get(0),
        1,
        0,
        0,
        null,
        new WrapperMessageBuilder().build());
    assertThat(messageHandlerCalls.get()).isEqualTo(1);

    verify(client, times(1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    shutdownListener.handle(
        new Client.ShutdownContext(Client.ShutdownContext.ShutdownReason.UNKNOWN));

    waitAtMost(() -> subscriptionCount.get() == 2);

    // metadata calls: the first registration, then the max number of attempts to get a replica,
    // then the last attempt that falls back to the leader
    verify(locator, times(1 + ConsumersCoordinator.MAX_ATTEMPT_BEFORE_FALLING_BACK_TO_LEADER + 1))
        .metadata("stream");

    // the consumer connection should be reset after the connection disruption
    verify(consumer, times(1)).setSubscriptionClient(isNull());

    verify(client, times(2))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class));

    assertThat(messageHandlerCalls.get()).isEqualTo(1);
    messageListener.handle(
        subscriptionIdCaptor.getAllValues().get(0),
        0,
        0,
        0,
        null,
        new WrapperMessageBuilder().build());
    assertThat(messageHandlerCalls.get()).isEqualTo(2);

    when(client.unsubscribe(subscriptionIdCaptor.getValue()))
        .thenReturn(new Client.Response(Constants.RESPONSE_CODE_OK));

    closingRunnable.run();
    verify(client, times(1)).unsubscribe(subscriptionIdCaptor.getValue());

    messageListener.handle(
        subscriptionIdCaptor.getValue(), 0, 0, 0, null, new WrapperMessageBuilder().build());
    assertThat(messageHandlerCalls.get()).isEqualTo(2);
  }

  @Test
  void pickSlotTest() {
    List<String> list = new ArrayList<>(ConsumersCoordinator.MAX_SUBSCRIPTIONS_PER_CLIENT);
    range(0, MAX_SUBSCRIPTIONS_PER_CLIENT).forEach(ignored -> list.add(null));
    AtomicInteger sequence = new AtomicInteger(0);
    int index = pickSlot(list, sequence);
    assertThat(index).isZero();
    list.set(index, "0");

    index = pickSlot(list, sequence);
    assertThat(index).isEqualTo(1);
    list.set(index, "1");
    index = pickSlot(list, sequence);
    assertThat(index).isEqualTo(2);
    list.set(index, "2");
    index = pickSlot(list, sequence);
    assertThat(index).isEqualTo(3);
    list.set(index, "3");

    list.set(1, null);
    index = pickSlot(list, sequence);
    assertThat(index).isEqualTo(4);
    list.set(index, "4");

    sequence.set(MAX_SUBSCRIPTIONS_PER_CLIENT - 2);

    index = pickSlot(list, sequence);
    assertThat(index).isEqualTo(254);
    list.set(index, "254");
    index = pickSlot(list, sequence);
    assertThat(index).isEqualTo(255);
    list.set(index, "255");

    // 0 is already taken, so we should get index 1 when we overflow
    index = pickSlot(list, sequence);
    assertThat(index).isEqualTo(1);
    list.set(index, "256");
    index = pickSlot(list, sequence);
    assertThat(index).isEqualTo(5);
  }

  @Test
  void byteBasedStrategySubscribesWithByteCreditUnitAndWindowAsInitialCredits() {
    when(locator.metadata("stream")).thenReturn(metadata(leader(), replica()));
    when(clientFactory.client(any())).thenReturn(client);
    when(client.byteCreditSupported()).thenReturn(true);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(responseOk());

    coordinator.subscribe(
        consumer,
        "stream",
        OffsetSpecification.first(),
        null,
        NO_OP_SUBSCRIPTION_LISTENER,
        NO_OP_TRACKING_CLOSING_CALLBACK,
        (offset, message) -> {},
        Collections.emptyMap(),
        ConsumerFlowStrategy.creditOnChunkArrival(ByteCapacity.B(1000)));

    verify(client, times(1))
        .subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            eq(1000),
            anyMap(),
            eq(ConsumerFlowStrategy.CreditUnit.BYTE));
  }

  @Test
  void byteBasedStrategyFailsWithStreamExceptionWhenBrokerDoesNotSupportByteCredit() {
    when(locator.metadata("stream")).thenReturn(metadata(leader(), replica()));
    when(clientFactory.client(any())).thenReturn(client);
    when(client.byteCreditSupported()).thenReturn(false);

    assertThatThrownBy(
            () ->
                coordinator.subscribe(
                    consumer,
                    "stream",
                    OffsetSpecification.first(),
                    null,
                    NO_OP_SUBSCRIPTION_LISTENER,
                    NO_OP_TRACKING_CLOSING_CALLBACK,
                    (offset, message) -> {},
                    Collections.emptyMap(),
                    ConsumerFlowStrategy.creditOnChunkArrival(ByteCapacity.kB(1))))
        .isInstanceOf(StreamException.class)
        .isNotInstanceOf(IllegalStateException.class);
    // must not loop looking for another manager on a node that will never support byte credit
    verify(clientFactory, times(1)).client(any());
  }

  @Test
  void byteBasedGrantsAreBatchedAcrossManyChunks() {
    when(locator.metadata("stream")).thenReturn(metadata(leader(), replica()));
    when(clientFactory.client(any())).thenReturn(client);
    when(client.byteCreditSupported()).thenReturn(true);
    when(consumer.isOpen()).thenReturn(true);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(responseOk());

    coordinator.subscribe(
        consumer,
        "stream",
        OffsetSpecification.first(),
        null,
        NO_OP_SUBSCRIPTION_LISTENER,
        NO_OP_TRACKING_CLOSING_CALLBACK,
        (offset, message) -> {},
        Collections.emptyMap(),
        ConsumerFlowStrategy.creditOnChunkArrival(ByteCapacity.B(1000)));

    byte subId = subscriptionIdCaptor.getValue();
    int chunkCost = 100;
    int chunkCount = 20;
    for (int i = 0; i < chunkCount; i++) {
      chunkListener.handle(client, subId, i, 1, chunkCost, chunkCost);
    }

    ArgumentCaptor<Integer> creditCaptor = ArgumentCaptor.forClass(Integer.class);
    verify(client, atLeastOnce())
        .credit(eq(subId), creditCaptor.capture(), eq(ConsumerFlowStrategy.CreditUnit.BYTE));
    int totalGranted = creditCaptor.getAllValues().stream().mapToInt(Integer::intValue).sum();
    // batching: fewer Credit frames than chunks, and never more bytes granted than received
    assertThat(creditCaptor.getAllValues()).hasSizeLessThan(chunkCount);
    assertThat(totalGranted).isGreaterThan(0).isLessThanOrEqualTo(chunkCost * chunkCount);
  }

  @Test
  void creditIsGrantedOnceEvenIfCustomStrategyCallsCreditsTwiceForTheSameChunk() {
    when(locator.metadata("stream")).thenReturn(metadata(leader(), replica()));
    when(clientFactory.client(any())).thenReturn(client);
    when(client.byteCreditSupported()).thenReturn(true);
    when(consumer.isOpen()).thenReturn(true);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(responseOk());

    ConsumerFlowStrategy flowStrategy =
        new ConsumerFlowStrategy() {
          @Override
          public int initialCredits() {
            return 1000;
          }

          @Override
          public CreditUnit unit() {
            return CreditUnit.BYTE;
          }

          @Override
          public MessageProcessedCallback start(Context context) {
            // a buggy custom strategy releasing the same chunk's credit twice
            context.credits(1);
            context.credits(1);
            return messageContext -> {};
          }
        };

    coordinator.subscribe(
        consumer,
        "stream",
        OffsetSpecification.first(),
        null,
        NO_OP_SUBSCRIPTION_LISTENER,
        NO_OP_TRACKING_CLOSING_CALLBACK,
        (offset, message) -> {},
        Collections.emptyMap(),
        flowStrategy);

    byte subId = subscriptionIdCaptor.getValue();
    // window = 1000, flush threshold = 750; chunk1 (100) does not flush on its own, chunk2 (200)
    // pushes credit to the threshold and flushes whatever is pending
    chunkListener.handle(client, subId, 0, 1, 100, 100);
    chunkListener.handle(client, subId, 1, 1, 200, 200);

    // 100, not 200: the second credits() call for chunk1 must not have doubled its release
    verify(client, times(1)).credit(subId, 100, ConsumerFlowStrategy.CreditUnit.BYTE);
    verify(client, never()).credit(eq(subId), eq(200), eq(ConsumerFlowStrategy.CreditUnit.BYTE));
  }

  @Test
  void byteBasedAccountantIsResetOnRecovery() throws Exception {
    scheduledExecutorService = createScheduledExecutorService();
    when(environment.scheduledExecutorService()).thenReturn(scheduledExecutorService);
    when(environment.recoveryBackOffDelayPolicy())
        .thenReturn(BackOffDelayPolicy.fixed(Duration.ofMillis(50)));
    when(consumer.isOpen()).thenReturn(true);
    when(locator.metadata("stream")).thenReturn(metadata(null, replica()));
    when(clientFactory.client(any())).thenReturn(client);
    when(client.byteCreditSupported()).thenReturn(true);

    AtomicInteger subscriptionCount = new AtomicInteger(0);
    when(client.subscribe(
            subscriptionIdCaptor.capture(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenAnswer(
            invocation -> {
              subscriptionCount.incrementAndGet();
              return responseOk();
            });

    int window = 1000;
    coordinator.subscribe(
        consumer,
        "stream",
        OffsetSpecification.first(),
        null,
        NO_OP_SUBSCRIPTION_LISTENER,
        NO_OP_TRACKING_CLOSING_CALLBACK,
        (offset, message) -> {},
        Collections.emptyMap(),
        ConsumerFlowStrategy.creditOnChunkArrival(ByteCapacity.B(window)));

    byte subId = subscriptionIdCaptor.getValue();
    // build up unflushed pending, below the flush threshold, without triggering a grant
    chunkListener.handle(client, subId, 0, 1, 200, 200);
    verify(client, never()).credit(eq(subId), anyInt(), eq(ConsumerFlowStrategy.CreditUnit.BYTE));

    shutdownListener.handle(
        new Client.ShutdownContext(Client.ShutdownContext.ShutdownReason.UNKNOWN));
    waitAtMost(() -> subscriptionCount.get() == 2);

    byte subId2 =
        subscriptionIdCaptor.getAllValues().get(subscriptionIdCaptor.getAllValues().size() - 1);
    // a chunk that exactly drains a freshly reset window: if the mirror had not been reset, the
    // stale pending bytes from before the disruption would be granted as well
    chunkListener.handle(client, subId2, 1, 1, window, window);
    verify(client, times(1)).credit(subId2, window, ConsumerFlowStrategy.CreditUnit.BYTE);
    verify(client, never()).credit(eq(subId2), eq(200), eq(ConsumerFlowStrategy.CreditUnit.BYTE));
  }

  static Client.Broker leader() {
    return new Client.Broker("leader", -1);
  }

  static Utils.BrokerWrapper leaderWrapper() {
    return new Utils.BrokerWrapper(leader(), true);
  }

  static List<Client.Broker> replicas() {
    return Arrays.asList(new Client.Broker("replica1", -1), new Client.Broker("replica2", -1));
  }

  static List<Utils.BrokerWrapper> nodeWrappers() {
    List<Utils.BrokerWrapper> wrappers = new ArrayList<>(replicaWrappers());
    wrappers.add(leaderWrapper());
    return wrappers;
  }

  static List<Utils.BrokerWrapper> replicaWrappers() {
    return replicas().stream().map(b -> new Utils.BrokerWrapper(b, false)).collect(toList());
  }

  List<Client.Broker> replica() {
    return replicas().subList(0, 1);
  }

  @Test
  void failureClassificationMatchesTheBlockingLoopItReplaces() {
    assertThat(recoverable(new ConnectionStreamException("closed"))).isTrue();
    assertThat(recoverable(new ClientClosedException())).isTrue();
    assertThat(recoverable(new StreamNotAvailableException("stream"))).isTrue();
    assertThat(
            recoverable(
                new StreamException(
                    "already exists", Constants.RESPONSE_CODE_SUBSCRIPTION_ID_ALREADY_EXISTS)))
        .isTrue();
    assertThat(recoverable(new StreamDoesNotExistException("stream"))).isFalse();
    assertThat(recoverable(new IllegalStateException("boom"))).isFalse();
    assertThat(recoverable(null)).isFalse();
  }

  @Test
  void exhaustedCandidateLookupExceptionIsClassifiedAsRefreshable() {
    // which is why the lookup phase must not use this classifier: a lookup that has exhausted its
    // retry policy is terminal, see AgentStateMachineTest
    assertThat(recoverable(new TimeoutStreamException("candidate lookup gave up"))).isTrue();
  }

  @Test
  void injectedEventExecutorGroupIsNotClosedByTheCoordinator() throws Exception {
    EventExecutorGroup group = new DefaultEventExecutorGroup(1);
    try {
      try (ConsumersCoordinator c =
          new ConsumersCoordinator(
              environment,
              ConsumersCoordinator.MAX_SUBSCRIPTIONS_PER_CLIENT,
              type -> "consumer-connection",
              clientFactory,
              false,
              brokerPicker(),
              group)) {
        assertThat(c).isNotNull();
      }
      assertThat(group.isShuttingDown()).isFalse();
      assertThat(group.isShutdown()).isFalse();
    } finally {
      group.shutdownGracefully(0, 10, TimeUnit.SECONDS).get(10, TimeUnit.SECONDS);
    }
  }

  @Test
  void ownEventExecutorGroupIsShutDownOnClose() throws Exception {
    // the coordinator from init() also holds one, so compare counts rather than absolute presence
    int before = coordinatorLoopThreadCount();
    ConsumersCoordinator c =
        new ConsumersCoordinator(
            environment,
            ConsumersCoordinator.MAX_SUBSCRIPTIONS_PER_CLIENT,
            type -> "consumer-connection",
            clientFactory,
            false,
            brokerPicker(),
            null);
    assertThat(coordinatorLoopThreadCount()).isEqualTo(before + 1);
    c.close();
    waitAtMost(() -> coordinatorLoopThreadCount() == before);
  }

  private static int coordinatorLoopThreadCount() {
    return (int)
        Thread.getAllStackTraces().keySet().stream()
            .filter(t -> t.getName().startsWith("rabbitmq-stream-consumer-coordinator-"))
            .filter(Thread::isAlive)
            .count();
  }

  private MessageListener firstMessageListener() {
    return this.messageListeners.get(0);
  }

  private MessageListener lastMessageListener() {
    return this.messageListeners.get(messageListeners.size() - 1);
  }

  private ScheduledExecutorService createScheduledExecutorService() {
    return createScheduledExecutorService(1);
  }

  private ScheduledExecutorService createScheduledExecutorService(int nbThreads) {
    ThreadFactory tf = ThreadUtils.threadFactory(info.getTestMethod().get().getName() + "-");
    return new ScheduledExecutorServiceWrapper(
        nbThreads == 1
            ? Executors.newSingleThreadScheduledExecutor(tf)
            : Executors.newScheduledThreadPool(nbThreads, tf));
  }

  // a connection of its own, open as long as the flag says so
  private Client mockClient(AtomicBoolean open) {
    Client c = mock(Client.class);
    when(c.isOpen()).then(invocation -> open.get());
    when(c.brokerVersion()).thenReturn("3.11.0");
    when(c.serverAdvertisedHost()).thenReturn(replica().get(0).getHost());
    when(c.serverAdvertisedPort()).thenReturn(replica().get(0).getPort());
    when(c.subscribe(
            anyByte(),
            anyString(),
            any(OffsetSpecification.class),
            anyInt(),
            anyMap(),
            any(ConsumerFlowStrategy.CreditUnit.class)))
        .thenReturn(responseOk());
    when(c.unsubscribe(anyByte())).thenReturn(responseOk());
    return c;
  }

  private static Response responseOk() {
    return new Response(Constants.RESPONSE_CODE_OK);
  }

  private static ConsumerFlowStrategy flowStrategy() {
    return ConsumerFlowStrategy.creditOnChunkArrival(10);
  }

  private void clientAdvertises(Client.Broker broker) {
    when(client.serverAdvertisedHost()).thenReturn(broker.getHost());
    when(client.serverAdvertisedPort()).thenReturn(broker.getPort());
  }
}
