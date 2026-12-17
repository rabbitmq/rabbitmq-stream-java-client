// Copyright (c) 2007-2026 Broadcom. All Rights Reserved.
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

import static com.rabbitmq.stream.impl.Assertions.assertThat;
import static com.rabbitmq.stream.impl.LoadBalancerClusterTest.LOAD_BALANCER_ADDRESS;
import static com.rabbitmq.stream.impl.TestUtils.BrokerVersion.RABBITMQ_4_1_2;
import static com.rabbitmq.stream.impl.TestUtils.newLoggerLevel;
import static com.rabbitmq.stream.impl.TestUtils.sync;
import static com.rabbitmq.stream.impl.TestUtils.waitAtMost;
import static com.rabbitmq.stream.impl.ThreadUtils.threadFactory;
import static com.rabbitmq.stream.impl.Tuples.pair;
import static java.util.stream.Collectors.toList;
import static java.util.stream.IntStream.range;
import static org.assertj.core.api.Assertions.assertThat;

import com.google.common.collect.Streams;
import com.google.common.util.concurrent.RateLimiter;
import com.rabbitmq.stream.BackOffDelayPolicy;
import com.rabbitmq.stream.Cli;
import com.rabbitmq.stream.ConfirmationHandler;
import com.rabbitmq.stream.Consumer;
import com.rabbitmq.stream.ConsumerBuilder;
import com.rabbitmq.stream.Environment;
import com.rabbitmq.stream.EnvironmentBuilder;
import com.rabbitmq.stream.MessageHandler;
import com.rabbitmq.stream.OffsetSpecification;
import com.rabbitmq.stream.Producer;
import com.rabbitmq.stream.ProducerBuilder;
import com.rabbitmq.stream.Resource;
import com.rabbitmq.stream.StreamCreator;
import com.rabbitmq.stream.impl.TestUtils.BrokerVersionAtLeast;
import com.rabbitmq.stream.impl.TestUtils.DisabledIfNotCluster;
import com.rabbitmq.stream.impl.TestUtils.Sync;
import com.rabbitmq.stream.impl.Tuples.Pair;
import io.netty.channel.ChannelOption;
import io.netty.channel.EventLoopGroup;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.time.format.DateTimeFormatter;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;
import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestInfo;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@DisabledIfNotCluster
@StreamTestInfrastructure
public class RecoveryClusterTest {

  private static final Logger LOGGER = LoggerFactory.getLogger(RecoveryClusterTest.class);

  // give some slack before first recovery attempt, especially on Docker
  static final Duration RECOVERY_INITIAL_DELAY = Duration.ofSeconds(10);
  static final Duration RECOVERY_DELAY = Duration.ofSeconds(2);
  // every assertion using this waits on a producer or consumer that has to recover first, and no
  // recovery attempt is made before the initial delay above, so the budget has to include it
  private static final Duration ASSERTION_TIMEOUT = RECOVERY_INITIAL_DELAY.plusSeconds(20);
  static List<String> nodes;
  static final List<String> URIS =
      range(5552, 5555).mapToObj(p -> "rabbitmq-stream://localhost:" + p).collect(toList());
  static final BackOffDelayPolicy BACK_OFF_DELAY_POLICY =
      BackOffDelayPolicy.fixedWithInitialDelay(RECOVERY_INITIAL_DELAY, RECOVERY_DELAY);
  Environment environment;
  TestInfo testInfo;
  EventLoopGroup eventLoopGroup;
  EnvironmentBuilder environmentBuilder;
  static List<Level> logLevels;
  static List<Class<?>> logClasses =
      List.of(
          //          ProducersCoordinator.class,
          //          ConsumersCoordinator.class,
          AsyncRetry.class, StreamEnvironment.class, ScheduledExecutorServiceWrapper.class);
  ScheduledExecutorService scheduledExecutorService;

  @BeforeAll
  static void initAll() {
    nodes = Cli.nodes();
    logLevels = logClasses.stream().map(c -> newLoggerLevel(c, Level.DEBUG)).collect(toList());
  }

  @BeforeEach
  void init(TestInfo info) {
    int availableProcessors = Utils.AVAILABLE_PROCESSORS;
    LOGGER.info("Available processors: {}", availableProcessors);
    ThreadFactory threadFactory = threadFactory("rabbitmq-stream-environment-scheduler-");
    scheduledExecutorService = Executors.newScheduledThreadPool(availableProcessors, threadFactory);
    // add some debug log messages
    scheduledExecutorService = new ScheduledExecutorServiceWrapper(scheduledExecutorService);
    environmentBuilder =
        Environment.builder()
            .recoveryBackOffDelayPolicy(BACK_OFF_DELAY_POLICY)
            .topologyUpdateBackOffDelayPolicy(BACK_OFF_DELAY_POLICY)
            .scheduledExecutorService(scheduledExecutorService)
            .requestedHeartbeat(Duration.ofSeconds(3))
            .netty()
            .eventLoopGroup(eventLoopGroup)
            .environmentBuilder();
    this.testInfo = info;
  }

  @AfterEach
  void tearDown() {
    if (environment != null) {
      environment.close();
    }
    if (scheduledExecutorService != null) {
      scheduledExecutorService.shutdownNow();
    }
  }

  @AfterAll
  static void tearDownAll() {
    if (logLevels != null) {
      Streams.zip(logClasses.stream(), logLevels.stream(), Tuples::pair)
          .forEach(t -> newLoggerLevel(t.v1(), t.v2()));
    }
  }

  @ParameterizedTest
  @CsvSource({
    "false,false",
    "true,true",
    "true,false",
  })
  void clusterRestart(boolean useLoadBalancer, boolean forceLeader) throws Exception {
    LOGGER.info(
        "Cluster restart test, use load balancer {}, force leader {}",
        useLoadBalancer,
        forceLeader);
    int streamCount = Utils.AVAILABLE_PROCESSORS;
    int producerCount = streamCount * 2;
    int consumerCount = streamCount * 2;

    if (useLoadBalancer) {
      environmentBuilder
          .host(LOAD_BALANCER_ADDRESS.host())
          .port(LOAD_BALANCER_ADDRESS.port())
          .addressResolver(addr -> LOAD_BALANCER_ADDRESS)
          .forceLeaderForProducers(forceLeader)
          .locatorConnectionCount(URIS.size());
      Duration nodeRetryDelay = Duration.ofMillis(100);
      // to make the test faster
      ((StreamEnvironmentBuilder) environmentBuilder).producerNodeRetryDelay(nodeRetryDelay);
      ((StreamEnvironmentBuilder) environmentBuilder).consumerNodeRetryDelay(nodeRetryDelay);
    } else {
      environmentBuilder.uris(URIS);
    }

    environment =
        environmentBuilder
            .netty()
            .bootstrapCustomizer(
                b -> {
                  b.option(
                      ChannelOption.CONNECT_TIMEOUT_MILLIS,
                      (int) BACK_OFF_DELAY_POLICY.delay(0).toMillis());
                })
            .environmentBuilder()
            .maxProducersByConnection(producerCount / 4)
            .maxConsumersByConnection(consumerCount / 4)
            .build();
    String streamPrefix = "rec-" + new Random().nextInt(1000);
    List<String> streams =
        range(0, streamCount).mapToObj(i -> streamPrefix + "-" + i).collect(toList());
    streams.forEach(
        s -> {
          try {
            environment.deleteStream(s);
          } catch (Exception e) {
            // ok
          }
          environment.streamCreator().stream(s).create();
        });
    List<ProducerState> producers = Collections.emptyList();
    List<ConsumerState> consumers = Collections.emptyList();
    java.util.function.Consumer<List<ProducerState>> producerInfo =
        ps -> {
          ps.forEach(
              p ->
                  LOGGER.info(
                      "Producer {} to stream '{}', state {} (last exception: '{}')",
                      p.id(),
                      p.stream(),
                      p.state(),
                      p.lastException));
        };
    java.util.function.Consumer<List<ConsumerState>> consumerInfo =
        cs -> {
          cs.forEach(
              c -> {
                LOGGER.info(
                    "Consumer {} from stream '{}', state {}", c.id(), c.stream(), c.state());
              });
        };
    try {
      producers =
          range(0, producerCount)
              .mapToObj(
                  i -> {
                    String s = streams.get(i % streams.size());
                    return new ProducerState(s, environment);
                  })
              .collect(toList());
      consumers =
          range(0, consumerCount)
              .mapToObj(
                  i -> {
                    String s = streams.get(i % streams.size());
                    return new ConsumerState(s, environment);
                  })
              .collect(toList());

      producers.forEach(ProducerState::start);

      List<Sync> syncs = producers.stream().map(p -> p.waitForNewMessages(100)).collect(toList());
      syncs.forEach(s -> assertThat(s).completes());

      syncs = consumers.stream().map(c -> c.waitForNewMessages(100)).collect(toList());
      syncs.forEach(s -> assertThat(s).completes());

      LOGGER.info("Producer information before cluster restart:");
      producerInfo.accept(producers);

      LOGGER.info("Consumer information before cluster restart:");
      consumerInfo.accept(consumers);

      restartCluster();

      Thread.sleep(BACK_OFF_DELAY_POLICY.delay(0).toMillis());

      List<Pair<ProducerState, Sync>> pSyncs =
          producers.stream().map(p -> pair(p, p.waitForNewMessages(1000))).collect(toList());
      pSyncs.forEach(
          p -> {
            LOGGER.info(
                "Checking publisher {} to {} still publishes", p.v1().id(), p.v1().stream());
            assertThat(p.v2()).completes(ASSERTION_TIMEOUT);
            LOGGER.info("Publisher to {} still publishes", p.v1());
          });

      List<Pair<ConsumerState, Sync>> cSyncs =
          consumers.stream().map(c -> pair(c, c.waitForNewMessages(1000))).collect(toList());
      cSyncs.forEach(
          p -> {
            LOGGER.info(
                "Checking consumer {} from {} still consumes", p.v1().id(), p.v1().stream());
            assertThat(p.v2()).completes(ASSERTION_TIMEOUT);
            LOGGER.info("Consumer {} from {} still consumes", p.v1().id(), p.v1().stream());
          });

      Map<String, Long> committedChunkIdPerStream = new LinkedHashMap<>(streamCount);
      streams.forEach(
          s ->
              committedChunkIdPerStream.put(s, environment.queryStreamStats(s).committedChunkId()));

      syncs = producers.stream().map(p -> p.waitForNewMessages(1000)).collect(toList());
      syncs.forEach(s -> assertThat(s).completes(ASSERTION_TIMEOUT));

      // stream stats come from the member on the locator node, which can be a lagging replica
      for (String s : streams) {
        long previous = committedChunkIdPerStream.get(s);
        waitAtMost(
            ASSERTION_TIMEOUT,
            () -> environment.queryStreamStats(s).committedChunkId() > previous,
            () -> "Committed chunk ID did not increase for stream " + s);
      }

    } finally {
      LOGGER.info("Environment information:");
      System.out.println(TestUtils.jsonPrettyPrint(environment.toString()));

      LOGGER.info("Producer information:");
      producerInfo.accept(producers);

      LOGGER.info("Consumer information:");
      consumerInfo.accept(consumers);

      LOGGER.info("Closing producers");
      producers.forEach(
          p -> {
            try {
              p.close();
            } catch (Exception e) {
              LOGGER.info("Error while closing producer to '{}': {}", p.stream(), e.getMessage());
            }
          });

      LOGGER.info("Stream status...");
      streams.forEach(RecoveryClusterTest::printStreamStatus);

      consumers.forEach(
          c -> {
            try {
              c.close();
            } catch (Exception e) {
              LOGGER.info("Error while closing from '{}': {}", c.stream(), e.getMessage());
            }
          });

      LOGGER.info("Deleting streams after test");
      try {
        streams.forEach(s -> environment.deleteStream(s));
      } catch (Exception e) {
        LOGGER.info("Error while deleting streams: {}", e.getMessage());
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  @BrokerVersionAtLeast(RABBITMQ_4_1_2)
  void sacWithClusterRestart(boolean superStream) throws Exception {
    environment =
        environmentBuilder
            .uris(URIS)
            .netty()
            .bootstrapCustomizer(
                b -> {
                  b.option(
                      ChannelOption.CONNECT_TIMEOUT_MILLIS,
                      (int) BACK_OFF_DELAY_POLICY.delay(0).toMillis());
                })
            .environmentBuilder()
            .maxConsumersByConnection(1)
            .build();

    int consumerCount = 3;
    AtomicLong lastOffset = new AtomicLong(0);
    String app = "app-name";
    String s = TestUtils.streamName(testInfo);
    ProducerState pState = null;
    List<ConsumerState> consumers = Collections.emptyList();
    try {
      StreamCreator sCreator = environment.streamCreator().stream(s);
      if (superStream) {
        sCreator = sCreator.superStream().partitions(1).creator();
      }
      sCreator.create();

      pState = new ProducerState(s, superStream, environment);
      pState.start();

      Map<Integer, Boolean> consumerStatus = new ConcurrentHashMap<>();
      consumers =
          IntStream.range(0, consumerCount)
              .mapToObj(
                  i ->
                      new ConsumerState(
                          s,
                          environment,
                          b -> {
                            b.singleActiveConsumer()
                                .name(app)
                                .noTrackingStrategy()
                                .consumerUpdateListener(
                                    ctx -> {
                                      consumerStatus.put(i, ctx.isActive());
                                      return OffsetSpecification.offset(lastOffset.get());
                                    });
                            if (superStream) {
                              b.superStream(s);
                            } else {
                              b.stream(s);
                            }
                          },
                          (ctx, m) -> lastOffset.set(ctx.offset())))
              .collect(toList());

      Sync sync = pState.waitForNewMessages(100);
      assertThat(sync).completes();
      sync = consumers.get(0).waitForNewMessages(100);
      assertThat(sync).completes();

      String streamArg = superStream ? s + "-0" : s;

      Callable<Void> checkConsumers =
          () -> {
            waitAtMost(
                ASSERTION_TIMEOUT,
                () -> {
                  List<Cli.SubscriptionInfo> subscriptions = Cli.listGroupConsumers(streamArg, app);
                  LOGGER.info("Group consumers: {}", subscriptions);
                  return subscriptions.size() == consumerCount
                      && subscriptions.stream()
                              .filter(sub -> sub.state().startsWith("active"))
                              .count()
                          == 1
                      && subscriptions.stream()
                              .filter(sub -> sub.state().startsWith("waiting"))
                              .count()
                          == 2;
                },
                () ->
                    "Group consumers not in expected state: "
                        + Cli.listGroupConsumers(streamArg, app));
            return null;
          };

      checkConsumers.call();

      restartCluster();

      Thread.sleep(BACK_OFF_DELAY_POLICY.delay(0).toMillis());

      sync = pState.waitForNewMessages(100);
      assertThat(sync).completes(ASSERTION_TIMEOUT);
      int activeIndex =
          consumerStatus.entrySet().stream()
              .filter(Map.Entry::getValue)
              .map(Map.Entry::getKey)
              .findFirst()
              .orElseThrow(() -> new IllegalStateException("No active consumer found"));

      sync = consumers.get(activeIndex).waitForNewMessages(100);
      assertThat(sync).completes(ASSERTION_TIMEOUT);

      checkConsumers.call();

    } finally {
      if (pState != null) {
        pState.close();
      }
      consumers.forEach(ConsumerState::close);
      if (superStream) {
        environment.deleteSuperStream(s);
      } else {
        environment.deleteStream(s);
      }
    }
  }

  private static class ProducerState implements AutoCloseable {

    private static final AtomicLong MSG_ID_SEQ = new AtomicLong(0);

    private static final byte[] BODY = "hello".getBytes(StandardCharsets.UTF_8);

    private final String stream;
    private final Producer producer;
    final RateLimiter limiter = RateLimiter.create(1000);
    Thread task;
    final AtomicBoolean stopped = new AtomicBoolean(false);
    final AtomicInteger acceptedCount = new AtomicInteger();
    final AtomicReference<Runnable> postConfirmed = new AtomicReference<>(() -> {});
    final AtomicReference<Throwable> lastException = new AtomicReference<>();
    final AtomicReference<Instant> lastExceptionInstant = new AtomicReference<>();

    private ProducerState(String stream, Environment environment) {
      this(stream, false, environment);
    }

    private ProducerState(String stream, boolean superStream, Environment environment) {
      this.stream = stream;
      ProducerBuilder builder = environment.producerBuilder();
      if (superStream) {
        builder.superStream(stream).routing(m -> m.getProperties().getMessageIdAsString());
      } else {
        builder.stream(stream);
      }
      this.producer = builder.build();
    }

    void start() {
      ConfirmationHandler confirmationHandler =
          confirmationStatus -> {
            if (confirmationStatus.isConfirmed()) {
              acceptedCount.incrementAndGet();
              postConfirmed.get().run();
            }
          };
      task =
          Executors.defaultThreadFactory()
              .newThread(
                  () -> {
                    while (!stopped.get() && !Thread.currentThread().isInterrupted()) {
                      try {
                        this.limiter.acquire(1);
                        this.producer.send(
                            producer
                                .messageBuilder()
                                .properties()
                                .messageId(MSG_ID_SEQ.getAndIncrement())
                                .messageBuilder()
                                .addData(BODY)
                                .build(),
                            confirmationHandler);
                      } catch (Throwable e) {
                        this.lastException.set(e);
                        this.lastExceptionInstant.set(Instant.now());
                      }
                    }
                  });
      task.start();
    }

    Sync waitForNewMessages(int messageCount) {
      Sync sync = sync(messageCount);
      AtomicInteger count = new AtomicInteger();
      this.postConfirmed.set(
          () -> {
            if (count.incrementAndGet() == messageCount) {
              this.postConfirmed.set(() -> {});
            }
            sync.down();
          });
      return sync;
    }

    String stream() {
      return this.stream;
    }

    long id() {
      return ((StreamProducer) this.producer).id();
    }

    Resource.State state() {
      return ((StreamProducer) this.producer).state();
    }

    String lastException() {
      if (this.lastException.get() == null) {
        return "no exception";
      } else {
        return this.lastException.get().getMessage()
            + " at "
            + DateTimeFormatter.ISO_INSTANT.format(lastExceptionInstant.get());
      }
    }

    @Override
    public void close() {
      stopped.set(true);
      task.interrupt();
      producer.close();
    }
  }

  private static class ConsumerState implements AutoCloseable {

    private final String stream;
    private final Consumer consumer;
    final AtomicInteger receivedCount = new AtomicInteger();
    final AtomicReference<Runnable> postHandle = new AtomicReference<>(() -> {});

    private ConsumerState(String stream, Environment environment) {
      this(stream, environment, b -> b.stream(stream), (ctx, m) -> {});
    }

    private ConsumerState(
        String stream,
        Environment environment,
        java.util.function.Consumer<ConsumerBuilder> customizer,
        MessageHandler delegateHandler) {
      this.stream = stream;
      ConsumerBuilder builder =
          environment
              .consumerBuilder()
              .offset(OffsetSpecification.first())
              .messageHandler(
                  (ctx, m) -> {
                    delegateHandler.handle(ctx, m);
                    receivedCount.incrementAndGet();
                    postHandle.get().run();
                  });
      customizer.accept(builder);
      this.consumer = builder.build();
    }

    Sync waitForNewMessages(int messageCount) {
      Sync sync = sync(messageCount);
      AtomicInteger count = new AtomicInteger();
      this.postHandle.set(
          () -> {
            if (count.incrementAndGet() == messageCount) {
              this.postHandle.set(() -> {});
            }
            sync.down();
          });
      return sync;
    }

    String stream() {
      return this.stream;
    }

    long id() {
      return ((StreamConsumer) this.consumer).id();
    }

    Resource.State state() {
      return ((StreamConsumer) this.consumer).state();
    }

    @Override
    public void close() {
      this.consumer.close();
    }
  }

  private static void restartCluster() {
    nodes.forEach(
        n -> {
          LOGGER.info("Restarting node {}...", n);
          Cli.restartNode(n);
          LOGGER.info("Restarted node {}.", n);
        });
    LOGGER.info("Rebalancing...");
    Cli.rebalance();
    LOGGER.info("Rebalancing over.");
  }

  private static void printStreamStatus(String stream) {
    // stream_status can fail on the broker side (case_clause in safe_get_overview/3),
    // this diagnostic must not replace the test outcome
    try {
      System.out.println(Cli.streamStatus(stream));
    } catch (Exception e) {
      LOGGER.info("Error while getting status of stream '{}': {}", stream, e.getMessage());
    }
  }
}
