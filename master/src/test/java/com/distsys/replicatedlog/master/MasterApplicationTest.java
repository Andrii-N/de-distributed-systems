package com.distsys.replicatedlog.master;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import com.google.gson.JsonArray;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import com.sun.net.httpserver.HttpServer;

import com.distsys.replicatedlog.common.ReplicationException;
import com.distsys.replicatedlog.common.Transport;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * MasterApplication over real HTTP, with a MasterNode over a fake Transport instead of running secondaries:
 * parsing w, the 201 / 400 / 502 / 405 mapping, and that w decides how long a POST waits (design doc, section 11)
 */
@Timeout(value = 10, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public class MasterApplicationTest {

    private static final List<String> SECONDARIES = List.of("secondary1", "secondary2");
    private static final long SLOW_MS = 600;
    /* "Answered at once": well below SLOW_MS, with room for a busy machine */
    private static final long FAST_MS = SLOW_MS / 2;

    private final HttpClient client = HttpClient.newHttpClient();
    private final ExecutorService fakeNetwork = Executors.newVirtualThreadPerTaskExecutor();
    private HttpServer server;

    @AfterEach
    void tearDown() {
        if (server != null) {
            server.stop(0);
        }
        fakeNetwork.shutdownNow();
    }

    @Test
    void postWithoutWIsAnsweredWithoutWaitingForSecondaries() throws Exception {
        start(Map.of("secondary1", slow(), "secondary2", slow()));

        long start = System.nanoTime();
        HttpResponse<String> response = post("{\"message\":\"hello\"}");

        assertEquals(201, response.statusCode(), response.body());
        assertTrue(elapsedMs(start) < FAST_MS, "no w means w=1: the master only, took " + elapsedMs(start) + "ms");
        JsonObject stored = JsonParser.parseString(response.body()).getAsJsonObject();
        assertEquals(1, stored.get("id").getAsLong());
        assertEquals("hello", stored.get("text").getAsString());
    }

    /* Design doc section 2: the response is the stored message, no echo of w and no ack count */
    @Test
    void responseBodyIsTheStoredMessageOnly() throws Exception {
        start(Map.of("secondary1", fast(), "secondary2", fast()));

        HttpResponse<String> response = post("{\"message\":\"hello\",\"w\":3}");

        assertEquals(201, response.statusCode(), response.body());
        assertEquals(Set.of("id", "text", "timestamp"), JsonParser.parseString(response.body()).getAsJsonObject().keySet());
    }

    @Test
    void writeConcernDecidesHowLongAPostWaits() throws Exception {
        start(Map.of("secondary1", fast(), "secondary2", slow()));

        long start = System.nanoTime();
        assertEquals(201, post("{\"message\":\"a\",\"w\":2}").statusCode());
        long w2Ms = elapsedMs(start);

        start = System.nanoTime();
        assertEquals(201, post("{\"message\":\"b\",\"w\":3}").statusCode());
        long w3Ms = elapsedMs(start);

        assertTrue(w2Ms < FAST_MS, "w=2 is met by the fast secondary, took " + w2Ms + "ms");
        assertTrue(w3Ms >= SLOW_MS, "w=3 must wait for the slow secondary, took " + w3Ms + "ms");
    }

    /* A slow w=3 POST must not hold up a w=1 POST: requests run in parallel (cached thread pool) */
    @Test
    void slowPostDoesNotBlockAFastOne() throws Exception {
        start(Map.of("secondary1", fast(), "secondary2", slow()));

        CompletableFuture<HttpResponse<String>> slowPost = client.sendAsync(
                postRequest("{\"message\":\"slow\",\"w\":3}"), HttpResponse.BodyHandlers.ofString());
        Thread.sleep(100);
        long start = System.nanoTime();
        HttpResponse<String> fastPost = post("{\"message\":\"fast\",\"w\":1}");

        assertEquals(201, fastPost.statusCode());
        assertTrue(elapsedMs(start) < FAST_MS, "w=1 must not wait behind the w=3 POST, took " + elapsedMs(start) + "ms");
        assertTrue(!slowPost.isDone(), "the w=3 POST should still be waiting");
        assertEquals(201, slowPost.join().statusCode());
    }

    @ParameterizedTest(name = "w={0}")
    @ValueSource(strings = {"0", "4", "-1", "2.5", "3.0", "\"2\"", "null", "true", "{}"})
    void invalidWriteConcernIsRejectedWith400AndNothingIsStored(String w) throws Exception {
        start(Map.of("secondary1", fast(), "secondary2", fast()));

        HttpResponse<String> response = post("{\"message\":\"m\",\"w\":" + w + "}");

        assertEquals(400, response.statusCode(), response.body());
        assertTrue(response.body().contains("w"), "the 400 body should say what was wrong: " + response.body());
        assertEquals(0, getMessages().size(), "a rejected POST must not store anything");
    }

    @ParameterizedTest(name = "body={0}")
    @ValueSource(strings = {"not json", "[1,2]", "\"text\"", "{}", "{\"w\":1}", "{\"message\":null}", "{\"message\":{}}", ""})
    void invalidBodyIsRejectedWith400(String body) throws Exception {
        start(Map.of("secondary1", fast(), "secondary2", fast()));

        assertEquals(400, post(body).statusCode());
        assertEquals(0, getMessages().size());
    }

    /* Design doc 7(c)/(d): a write concern that can't be met is a 502, and nothing is rolled back */
    @Test
    void unreachableWriteConcernIs502AndTheMessageStaysOnTheMaster() throws Exception {
        start(Map.of("secondary1", fast(), "secondary2", failing()));

        HttpResponse<String> response = post("{\"message\":\"m\",\"w\":3}");

        assertEquals(502, response.statusCode(), response.body());
        assertEquals(1, getMessages().size(), "no rollback: a 502 means the write may have happened");
    }

    @Test
    void failingSecondaryDoesNotMatterWhenWDoesNotNeedIt() throws Exception {
        start(Map.of("secondary1", fast(), "secondary2", failing()));

        assertEquals(201, post("{\"message\":\"a\",\"w\":1}").statusCode());
        assertEquals(201, post("{\"message\":\"b\",\"w\":2}").statusCode());
    }

    @Test
    void getListsMessagesInWriteOrder() throws Exception {
        start(Map.of("secondary1", fast(), "secondary2", fast()));
        post("{\"message\":\"a\"}");
        post("{\"message\":\"b\",\"w\":3}");

        JsonArray messages = getMessages();

        assertEquals(2, messages.size());
        assertEquals("a", messages.get(0).getAsJsonObject().get("text").getAsString());
        assertEquals("b", messages.get(1).getAsJsonObject().get("text").getAsString());
    }

    @Test
    void otherMethodsAreRejectedWith405() throws Exception {
        start(Map.of("secondary1", fast(), "secondary2", fast()));

        HttpRequest put = HttpRequest.newBuilder(uri()).PUT(HttpRequest.BodyPublishers.ofString("{}")).build();

        assertEquals(405, client.send(put, HttpResponse.BodyHandlers.ofString()).statusCode());
    }

    /* ---- fake secondaries: what the Transport answers per target ---- */

    private interface FakeSecondary {
        CompletableFuture<Void> receive(String to);
    }

    private FakeSecondary fast() {
        return to -> CompletableFuture.completedFuture(null);
    }

    private FakeSecondary slow() {
        return to -> CompletableFuture.runAsync(() -> sleep(SLOW_MS), fakeNetwork);
    }

    private FakeSecondary failing() {
        return to -> CompletableFuture.failedFuture(new ReplicationException(to + " is down"));
    }

    private void start(Map<String, FakeSecondary> secondaries) throws IOException {
        Transport transport = (from, to, message) -> secondaries.get(to).receive(to);
        MasterNode node = new MasterNode(new ReplicationCoordinator(transport, "master", SECONDARIES));
        server = new MasterApplication(node).start(0);
    }

    private HttpResponse<String> post(String body) throws IOException, InterruptedException {
        return client.send(postRequest(body), HttpResponse.BodyHandlers.ofString());
    }

    private HttpRequest postRequest(String body) {
        return HttpRequest.newBuilder(uri())
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body))
                .build();
    }

    private JsonArray getMessages() throws IOException, InterruptedException {
        HttpResponse<String> response = client.send(HttpRequest.newBuilder(uri()).GET().build(), HttpResponse.BodyHandlers.ofString());
        assertEquals(200, response.statusCode());
        return JsonParser.parseString(response.body()).getAsJsonArray();
    }

    private URI uri() {
        return URI.create("http://localhost:" + server.getAddress().getPort() + "/messages");
    }

    private static long elapsedMs(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000;
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ReplicationException("interrupted");
        }
    }
}
