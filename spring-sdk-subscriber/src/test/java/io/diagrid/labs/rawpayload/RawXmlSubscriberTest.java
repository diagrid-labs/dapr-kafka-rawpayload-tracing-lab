package io.diagrid.labs.rawpayload;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.BufferedReader;
import java.io.File;
import java.io.InputStreamReader;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

/**
 * Characterization tests for the plain Java subscriber at the repo root. It is started the
 * way the README does (java RawXmlSubscriber.java) on a free port, then called over HTTP.
 */
class RawXmlSubscriberTest {

  private static final String XML_A =
      "<PaymentRequest><TxnId>TXN-A-001</TxnId><Amount>1500.00</Amount></PaymentRequest>";
  private static final String XML_B =
      "<PaymentRequest><TxnId>TXN-B-002</TxnId><Amount>2750.00</Amount></PaymentRequest>";
  private static final String TRACEPARENT =
      "00-4bf92f3577b34da6a3ce929d0e0e4736-62f43b4078cb5ee5-01";

  private static Process process;
  private static int port;
  private static final BlockingQueue<String> output = new LinkedBlockingQueue<>();
  private static final HttpClient client = HttpClient.newHttpClient();

  @BeforeAll
  static void startSubscriber() throws Exception {
    try (ServerSocket socket = new ServerSocket(0)) {
      port = socket.getLocalPort();
    }
    // The module sits in <repo>/spring-sdk-subscriber, the script in <repo>.
    File repoRoot = Path.of("").toAbsolutePath().getParent().toFile();
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    ProcessBuilder builder = new ProcessBuilder(java, "RawXmlSubscriber.java")
        .directory(repoRoot)
        .redirectErrorStream(true);
    builder.environment().put("APP_PORT", String.valueOf(port));
    process = builder.start();

    Thread reader = new Thread(() -> {
      try (BufferedReader in = new BufferedReader(
          new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
        String line;
        while ((line = in.readLine()) != null) {
          output.add(line);
        }
      } catch (Exception ignored) {
        // process ended
      }
    });
    reader.setDaemon(true);
    reader.start();

    String first = output.poll(60, TimeUnit.SECONDS);
    assertThat(first).isEqualTo("RawXmlSubscriber listening on :" + port);
  }

  @AfterAll
  static void stopSubscriber() throws Exception {
    if (process != null) {
      process.destroy();
      process.waitFor(10, TimeUnit.SECONDS);
    }
  }

  @Test
  void subscriptionListDeclaresTheRawPayloadTopic() throws Exception {
    HttpResponse<String> response = send(HttpRequest.newBuilder(url("/dapr/subscribe")).GET());

    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(response.headers().firstValue("Content-Type")).contains("application/json");
    assertThat(response.body()).isEqualTo("[{\"pubsubname\":\"kafka-pubsub\","
        + "\"topic\":\"payments-incoming\",\"route\":\"/payments\","
        + "\"metadata\":{\"rawPayload\":\"true\"}}]");
  }

  @Test
  void traceparentHeaderGivesTheTraceIdAndPayloadIsDecoded() throws Exception {
    output.clear();
    HttpResponse<String> response = post(body(XML_B), TRACEPARENT);

    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(response.body()).isEqualTo("{\"status\":\"SUCCESS\"}");
    assertThat(nextLine()).isEqualTo("traceId=4bf92f3577b34da6a3ce929d0e0e4736 transactionId=TXN-B-002"
        + " traceparent=" + TRACEPARENT + " xml=" + XML_B);
  }

  @Test
  void missingTraceparentIsReportedAsNone() throws Exception {
    output.clear();
    HttpResponse<String> response = post(body(XML_A), null);

    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(nextLine()).isEqualTo(
        "traceId=<none> transactionId=TXN-A-001 traceparent=null xml=" + XML_A);
  }

  @Test
  void bodyWithoutDataBase64IsUsedAsIs() throws Exception {
    output.clear();
    HttpResponse<String> response = post(XML_A, TRACEPARENT);

    assertThat(response.statusCode()).isEqualTo(200);
    assertThat(nextLine()).isEqualTo("traceId=4bf92f3577b34da6a3ce929d0e0e4736 transactionId=TXN-A-001"
        + " traceparent=" + TRACEPARENT + " xml=" + XML_A);
  }

  @Test
  void payloadWithoutTxnIdHasUnknownTransactionId() throws Exception {
    output.clear();
    post(body("<PaymentRequest/>"), TRACEPARENT);

    assertThat(nextLine()).contains("transactionId=<unknown>").endsWith("xml=<PaymentRequest/>");
  }

  private static String nextLine() throws InterruptedException {
    String line = output.poll(10, TimeUnit.SECONDS);
    assertThat(line).isNotNull();
    return line;
  }

  private static String body(String xml) {
    String data64 = Base64.getEncoder().encodeToString(xml.getBytes(StandardCharsets.UTF_8));
    return "{\"specversion\":\"1.0\",\"id\":\"1\",\"data_base64\":\"" + data64 + "\"}";
  }

  private static URI url(String path) {
    return URI.create("http://localhost:" + port + path);
  }

  private static HttpResponse<String> post(String body, String traceparent) throws Exception {
    HttpRequest.Builder request = HttpRequest.newBuilder(url("/payments"))
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(body));
    if (traceparent != null) {
      request.header("traceparent", traceparent);
    }
    return send(request);
  }

  private static HttpResponse<String> send(HttpRequest.Builder request) throws Exception {
    return client.send(request.build(), HttpResponse.BodyHandlers.ofString());
  }
}
