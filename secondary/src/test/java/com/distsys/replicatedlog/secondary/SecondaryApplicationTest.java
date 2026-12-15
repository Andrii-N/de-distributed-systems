package com.distsys.replicatedlog.secondary;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.io.IOException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import com.distsys.replicatedlog.common.Message;
import com.sun.net.httpserver.HttpServer;
import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class SecondaryApplicationTest {

    private HttpServer server;
    private final HttpClient client = HttpClient.newHttpClient();

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.stop(0);
        }
    }

    @Test
    void replicateMessagesAndListInArrivingOrder() throws IOException, InterruptedException {
        server = new SecondaryApplication(new SecondaryNode("secondary1", 0)).start(0);
        int port = server.getAddress().getPort();

        replicate(port, new Message(1,"first", 1234L));
        replicate(port, new Message(2,"second", 12345L));

        HttpResponse<String> response = client.send(
                HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/messages")).GET().build(),
                HttpResponse.BodyHandlers.ofString());

        assertEquals(200, response.statusCode());
        JsonArray messages = JsonParser.parseString(response.body()).getAsJsonArray();
        assertEquals(2, messages.size());
        assertEquals("first", messages.get(0).getAsJsonObject().get("text").getAsString());
        assertEquals("second", messages.get(1).getAsJsonObject().get("text").getAsString());
    }

    /*
     * Milestone 9 (design doc section 11): the ack waits for the delay, and GET during the delay doesn't show
     * the message yet, because the secondary sleeps before storing. Iteration 1 showed it mid-delay.
     */
    @Test
    void replicateAcksAfterTheDelayAndGetDoesNotShowTheMessageMeanwhile() throws Exception {
        long delayMs = 1000;
        server = new SecondaryApplication(new SecondaryNode("secondary1", delayMs)).start(0);
        int port = server.getAddress().getPort();

        long start = System.currentTimeMillis();
        CompletableFuture<HttpResponse<String>> ack = client.sendAsync(replicateRequest(port, new Message(1, "slow", 1234L)),
                HttpResponse.BodyHandlers.ofString());
        Thread.sleep(delayMs / 3);

        assertEquals(0, getMessages(port).size(), "GET during the delay must not show the message");
        assertEquals(200, ack.get(5, TimeUnit.SECONDS).statusCode());
        long elapsed = System.currentTimeMillis() - start;
        assertTrue(elapsed >= delayMs, "the ack should come after the delay, took " + elapsed + "ms");
        assertEquals(1, getMessages(port).size(), "once acked, the message is listed");
    }

    @Test
    void getMessagesRespondsWithJsonContentType() throws IOException, InterruptedException {
        server = new SecondaryApplication(new SecondaryNode("secondary1", 0)).start(0);
        int port = server.getAddress().getPort();

        HttpResponse<String> response = send(port, "/messages", HttpRequest.newBuilder().GET());

        assertEquals(200, response.statusCode());
        assertTrue(response.headers().firstValue("Content-Type").orElse("").startsWith("application/json"));
        assertEquals("[]", response.body());
    }

    @Test
    void wrongMethodsAreRejectedWith405() throws IOException, InterruptedException {
        server = new SecondaryApplication(new SecondaryNode("secondary1", 0)).start(0);
        int port = server.getAddress().getPort();

        assertEquals(405, send(port, "/replicate", HttpRequest.newBuilder().GET()).statusCode());
        assertEquals(405, send(port, "/messages", HttpRequest.newBuilder().POST(HttpRequest.BodyPublishers.ofString("{}"))).statusCode());
    }

    @Test
    void invalidReplicateBodiesAreRejectedWith400AndNotStored() throws IOException, InterruptedException {
        SecondaryNode node = new SecondaryNode("secondary1", 0);
        server = new SecondaryApplication(node).start(0);
        int port = server.getAddress().getPort();

        for (String body : new String[] {
                "not json",
                "{\"text\":\"hi\",\"timestamp\":1}",
                "{\"id\":\"1\",\"text\":\"hi\",\"timestamp\":1}",
                "{\"id\":0,\"text\":\"hi\",\"timestamp\":1}",
                /* Valid JSON but not an object: used to end up as 503 (bug from Milestone 2, fixed in 9.6) */
                "[1,2]",
                "\"text\"",
                "42"}) {
            HttpResponse<String> response = send(port, "/replicate", HttpRequest.newBuilder()
                    .header("Content-Type", "application/json")
                    .POST(HttpRequest.BodyPublishers.ofString(body)));
            assertEquals(400, response.statusCode(), "body: " + body);
        }

        assertTrue(node.listMsgs().isEmpty());
    }

    /*
     * A receive that fails, e.g. an interrupted delay, stored nothing (the delay runs before storing), so the
     * secondary must answer with an error instead of no response at all (bug from Milestone 2, fixed in 9.6)
     */
    @Test
    void failedReceiveIsAnsweredWith503AndNotAcked() throws Exception {
        SecondaryNode failing = new SecondaryNode("secondary1", 0) {
            @Override
            public ReceiveOutcome receiveMessage(Message message) {
                throw new RuntimeException("Interrupted while simulating replication delay");
            }
        };
        server = new SecondaryApplication(failing).start(0);
        int port = server.getAddress().getPort();

        HttpResponse<String> response = client.send(replicateRequest(port, new Message(1, "m", 1L)),
                HttpResponse.BodyHandlers.ofString());

        assertEquals(503, response.statusCode(), response.body());
        assertTrue(response.body().contains("not stored"), response.body());
        assertEquals(0, getMessages(port).size());
    }

    private HttpResponse<String> send(int port, String path, HttpRequest.Builder builder) throws IOException, InterruptedException {
        return client.send(builder.uri(URI.create("http://localhost:" + port + path)).build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpRequest replicateRequest(int port, Message message) {
        return HttpRequest.newBuilder(URI.create("http://localhost:" + port + "/replicate"))
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(message.toJson().toString()))
            .build();
    }

    private JsonArray getMessages(int port) throws IOException, InterruptedException {
        HttpResponse<String> response = send(port, "/messages", HttpRequest.newBuilder().GET());
        assertEquals(200, response.statusCode());
        return JsonParser.parseString(response.body()).getAsJsonArray();
    }

    private void replicate(int port, Message message) throws IOException, InterruptedException {
        HttpResponse<String> response = client.send(replicateRequest(port, message), HttpResponse.BodyHandlers.ofString());
        JsonObject responseJson = JsonParser.parseString(response.body()).getAsJsonObject();
        assertEquals(200, response.statusCode());
        assertEquals(message.getText(), responseJson.get("text").getAsString());
    }
}
