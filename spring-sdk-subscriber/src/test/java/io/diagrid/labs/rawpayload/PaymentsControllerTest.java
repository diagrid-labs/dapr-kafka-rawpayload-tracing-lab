package io.diagrid.labs.rawpayload;

import static org.assertj.core.api.Assertions.assertThat;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;

/**
 * Characterization tests for the Spring subscriber. They call the app over HTTP the way
 * daprd does: GET /dapr/subscribe for the subscription list, POST /payments for a message.
 * No sidecar or Kafka is involved, so the tests are fast and need no containers.
 */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class PaymentsControllerTest {

  private static final String XML_A =
      "<PaymentRequest><TxnId>TXN-A-001</TxnId><Amount>1500.00</Amount></PaymentRequest>";
  private static final String XML_B =
      "<PaymentRequest><TxnId>TXN-B-002</TxnId><Amount>2750.00</Amount></PaymentRequest>";
  private static final String TRACEPARENT =
      "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
  private static final String HEADER_TRACEPARENT =
      "00-4bf92f3577b34da6a3ce929d0e0e4736-3a8de25d5d46ae6e-01";

  @Value("${local.server.port}")
  private int port;

  private final HttpClient client = HttpClient.newHttpClient();
  private final Logger controllerLogger = (Logger) LoggerFactory.getLogger(PaymentsController.class);
  private ListAppender<ILoggingEvent> appender;

  @BeforeEach
  void captureLogs() {
    appender = new ListAppender<>();
    appender.start();
    controllerLogger.addAppender(appender);
  }

  @AfterEach
  void releaseLogs() {
    controllerLogger.detachAppender(appender);
  }

  @Test
  void subscriptionListDeclaresTheRawPayloadTopic() throws Exception {
    HttpResponse<String> response = client.send(
        HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/dapr/subscribe")).GET().build(),
        HttpResponse.BodyHandlers.ofString());

    assertThat(response.statusCode()).isEqualTo(200);
    String body = response.body();
    assertThat(body).contains("\"pubsubName\":\"kafka-pubsub\"");
    assertThat(body).contains("\"topic\":\"payments-incoming\"");
    assertThat(body).contains("\"route\":\"/payments\"");
    assertThat(body).contains("\"rawPayload\":\"true\"");
  }

  @Test
  void messageWithoutKafkaHeaderHasTheTraceparentOnlyInTheHttpHeader() throws Exception {
    HttpResponse<String> response = post(cloudEvent(XML_A, null), HEADER_TRACEPARENT);

    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(logged()).containsExactly(
        "header traceparent=" + HEADER_TRACEPARENT + " cloudevent traceparent=null xml=" + XML_A);
  }

  @Test
  void messageWithKafkaTraceparentHeaderAlsoCarriesItInTheCloudEvent() throws Exception {
    HttpResponse<String> response = post(cloudEvent(XML_B, TRACEPARENT), HEADER_TRACEPARENT);

    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(logged()).containsExactly(
        "header traceparent=" + HEADER_TRACEPARENT + " cloudevent traceparent=" + TRACEPARENT + " xml=" + XML_B);
  }

  @Test
  void traceparentHttpHeaderIsOptional() throws Exception {
    HttpResponse<String> response = post(cloudEvent(XML_A, null), null);

    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(logged()).containsExactly(
        "header traceparent=null cloudevent traceparent=null xml=" + XML_A);
  }

  @Test
  void payloadIsDecodedFromDataBase64Untouched() throws Exception {
    String odd = "<PaymentRequest>\n  <Note>café &amp; €</Note>\n</PaymentRequest>";
    HttpResponse<String> response = post(cloudEvent(odd, null), HEADER_TRACEPARENT);

    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(logged()).hasSize(1);
    assertThat(logged().get(0)).endsWith("xml=" + odd);
  }

  private List<String> logged() {
    return appender.list.stream().map(ILoggingEvent::getFormattedMessage).toList();
  }

  private static String cloudEvent(String xml, String traceparent) {
    String data64 = Base64.getEncoder().encodeToString(xml.getBytes(StandardCharsets.UTF_8));
    return "{\"specversion\":\"1.0\",\"id\":\"1\",\"source\":\"kafka-pubsub\","
        + "\"type\":\"com.dapr.event.sent\",\"topic\":\"payments-incoming\","
        + "\"pubsubname\":\"kafka-pubsub\",\"datacontenttype\":\"application/octet-stream\","
        + (traceparent == null ? "" : "\"traceparent\":\"" + traceparent + "\",")
        + "\"data_base64\":\"" + data64 + "\"}";
  }

  private HttpResponse<String> post(String json, String traceparentHeader) throws Exception {
    HttpRequest.Builder request = HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/payments"))
        .header("Content-Type", "application/cloudevents+json")
        .POST(HttpRequest.BodyPublishers.ofString(json));
    if (traceparentHeader != null) {
      request.header("traceparent", traceparentHeader);
    }
    return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
  }
}
