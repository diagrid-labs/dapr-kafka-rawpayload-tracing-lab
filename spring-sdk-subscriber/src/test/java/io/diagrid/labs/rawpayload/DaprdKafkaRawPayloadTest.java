package io.diagrid.labs.rawpayload;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.io.IOException;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.utility.DockerImageName;

/**
 * Runs the lab for real: Kafka and daprd in containers, this Spring subscriber on the host.
 * Records are published straight to Kafka (no Dapr on the producer side), then the test
 * checks what the subscriber receives, as in the README. The daprd tag comes from
 * DAPR_IMAGE_TAG (default 1.19.2); the Kafka tag is the one in docker-compose.yaml.
 * Placement and scheduler are not started: pub/sub does not need them.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.DEFINED_PORT)
class DaprdKafkaRawPayloadTest {

  private static final String TAG = System.getenv().getOrDefault("DAPR_IMAGE_TAG", "1.19.2");
  private static final String TOPIC = "payments-incoming";
  private static final String XML_A =
      "<PaymentRequest><TxnId>TXN-A-001</TxnId><Amount>1500.00</Amount></PaymentRequest>";
  private static final String XML_B =
      "<PaymentRequest><TxnId>TXN-B-002</TxnId><Amount>2750.00</Amount></PaymentRequest>";
  private static final String PROBE = "<Probe/>";
  private static final String KAFKA_TRACEPARENT =
      "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
  private static final String TRACEPARENT_FORMAT = "00-[0-9a-f]{32}-[0-9a-f]{16}-01";

  private static final int APP_PORT = freePort();
  private static final Network NETWORK = Network.newNetwork();
  // Same image and settings as docker-compose.yaml, except the advertised address, which is
  // the network alias so that daprd can reach the broker. Keep this tag equal to the one in
  // docker-compose.yaml (nothing checks it; Dependabot bumps only the compose file).
  private static final GenericContainer<?> KAFKA =
      new GenericContainer<>(DockerImageName.parse("apache/kafka:3.9.0"))
          .withNetwork(NETWORK)
          .withNetworkAliases("kafka")
          .withEnv("KAFKA_NODE_ID", "1")
          .withEnv("KAFKA_PROCESS_ROLES", "broker,controller")
          .withEnv("KAFKA_LISTENERS", "PLAINTEXT://:9092,CONTROLLER://:9093")
          .withEnv("KAFKA_ADVERTISED_LISTENERS", "PLAINTEXT://kafka:9092")
          .withEnv("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
          .withEnv("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP", "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT")
          .withEnv("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9093")
          .withEnv("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
          .withEnv("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
          .withEnv("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
          .withEnv("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
          .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "true")
          .waitingFor(Wait.forLogMessage(".*Kafka Server started.*", 1)
              .withStartupTimeout(Duration.ofMinutes(2)));
  private static GenericContainer<?> daprd;

  @DynamicPropertySource
  static void port(DynamicPropertyRegistry registry) {
    registry.add("server.port", () -> APP_PORT);
  }

  private final Logger controllerLogger = (Logger) LoggerFactory.getLogger(PaymentsController.class);
  private ListAppender<ILoggingEvent> appender;

  @BeforeEach
  void startDaprdAndWaitForSubscription() throws Exception {
    if (appender != null) {
      controllerLogger.detachAppender(appender);
    }
    appender = new ListAppender<>();
    appender.start();
    controllerLogger.addAppender(appender);

    if (daprd == null) {
      startContainers();
      waitForSubscription();
    }
    appender.list.clear();
  }

  @AfterAll
  static void stopContainers() {
    if (daprd != null) {
      daprd.stop();
    }
    KAFKA.stop();
    NETWORK.close();
  }

  @Test
  void recordWithoutHeadersGetsATraceparentFromDaprd() throws Exception {
    publish(XML_A, null);

    String[] message = awaitMessage(XML_A);

    // A new, sampled trace: a real trace id and span id, sampled flag 01.
    assertThat(message[0]).matches(TRACEPARENT_FORMAT).doesNotStartWith("00-00000000");
    assertThat(message[0]).endsWith("-01");
    assertThat(message[1]).isEqualTo("null");
  }

  @Test
  void recordWithTraceparentHeaderKeepsTheTraceId() throws Exception {
    publish(XML_B, KAFKA_TRACEPARENT);

    String[] message = awaitMessage(XML_B);

    assertThat(message[0]).matches("00-4bf92f3577b34da6a3ce929d0e0e4736-[0-9a-f]{16}-[0-9a-f]{2}");
    assertThat(message[1]).isEqualTo(KAFKA_TRACEPARENT);
  }

  private static void startContainers() throws IOException {
    KAFKA.start();

    // The lab's own component, with the broker address swapped for the container network.
    String component = Files.readString(Path.of("..", "resources", "kafka-pubsub.yaml"))
        .replace("localhost:19092", "kafka:9092");

    daprd = new GenericContainer<>(DockerImageName.parse("daprio/daprd:" + TAG)
        .asCompatibleSubstituteFor("daprio/daprd:1.19.1"))
        .withNetwork(NETWORK)
        .withExtraHost("host.docker.internal", "host-gateway")
        .withCopyToContainer(Transferable.of(component), "/components/kafka-pubsub.yaml")
        .withCopyToContainer(Transferable.of(Files.readString(Path.of("..", "config.yaml"))),
            "/config/config.yaml")
        .withCommand("./daprd",
            "--app-id", "spring-sdk-subscriber",
            "--app-port", String.valueOf(APP_PORT),
            "--app-channel-address", "host.docker.internal",
            "--resources-path", "/components",
            "--config", "/config/config.yaml")
        .waitingFor(Wait.forLogMessage(".*initialized. Status: Running.*", 1)
            .withStartupTimeout(Duration.ofMinutes(2)));
    daprd.start();
  }

  /** Publishes probes until one reaches the subscriber, so no real record is sent too early. */
  private void waitForSubscription() throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
    while (System.nanoTime() < deadline) {
      publish(PROBE, null);
      TimeUnit.SECONDS.sleep(1);
      if (messages().stream().anyMatch(m -> m.contains("xml=" + PROBE))) {
        return;
      }
    }
    throw new AssertionError("The subscription never became live. daprd logs:\n" + daprd.getLogs());
  }

  /** Publishes with the console producer inside the Kafka container, as the README does. */
  private static void publish(String xml, String traceparent) throws Exception {
    String headers = traceparent == null ? "" : "traceparent:" + traceparent + "\t";
    String options = traceparent == null ? "" : " --property parse.headers=true";
    var result = KAFKA.execInContainer("sh", "-c",
        "printf '%s' '" + headers + xml + "\n' | /opt/kafka/bin/kafka-console-producer.sh"
            + " --bootstrap-server kafka:9092 --topic " + TOPIC + options);
    assertThat(result.getExitCode()).as(result.getStderr()).isZero();
  }

  private List<String> messages() {
    return List.copyOf(appender.list).stream().map(ILoggingEvent::getFormattedMessage).toList();
  }

  /** Waits for the logged message with this XML; returns {header traceparent, cloudevent traceparent}. */
  private String[] awaitMessage(String xml) throws Exception {
    long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
    while (System.nanoTime() < deadline) {
      for (String m : messages()) {
        if (m.endsWith("xml=" + xml)) {
          String header = m.substring("header traceparent=".length(), m.indexOf(" cloudevent"));
          String cloudEvent = m.substring(m.indexOf("cloudevent traceparent=")
              + "cloudevent traceparent=".length(), m.indexOf(" xml="));
          return new String[] {header, cloudEvent};
        }
      }
      TimeUnit.MILLISECONDS.sleep(200);
    }
    throw new AssertionError("No message with xml=" + xml + " arrived. Seen: " + messages());
  }

  private static int freePort() {
    try (ServerSocket socket = new ServerSocket(0)) {
      return socket.getLocalPort();
    } catch (IOException e) {
      throw new IllegalStateException(e);
    }
  }
}
