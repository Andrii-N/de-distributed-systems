package com.distsys.replicatedlog.master;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.http.HttpClient;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import com.google.gson.JsonObject;
import com.google.gson.JsonParseException;
import com.distsys.replicatedlog.common.HttpSupport;
import com.distsys.replicatedlog.common.Message;
import com.distsys.replicatedlog.common.ReplicationException;

/**
 * Master node of the replicated log: the HTTP adapter around {@link MasterNode}.
 *
 * Exposes:
 *  - POST /messages : {"message": "...", "w": 2}. Appends the message, replicates it to every secondary, and
 *                     responds once w nodes (master included) hold it; a missing w means 1 (design doc, sections 1, 2, 11).
 *                     201 with the stored message, 400 for an invalid body or w, 502 when w can't be reached.
 *  - GET  /messages : returns every message in the master's log.
 */
public final class MasterApplication {

    private static final Logger log = LoggerFactory.getLogger(MasterApplication.class);

    private final MasterNode masterNode;

    public MasterApplication(MasterNode masterNode) {
        this.masterNode = masterNode;
    }

    public static void main(String[] args) throws IOException {
        /* Logical name of this node */
        String nodeId = HttpSupport.readNodeId("master");
        Map<String, String> secondaryUrls = HttpSupport.readSecondaries("http://localhost:8081");

        HttpClient httpClient = HttpClient.newHttpClient();
        ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();

        /* Node id -> client; clients keyed by node id; HttpTransport routes by these ids */
        Map<String, SecondaryClient> secondaries = new LinkedHashMap<>();
        secondaryUrls.forEach((name, url) -> secondaries.put(name, new SecondaryClient(name, url, httpClient)));

        HttpTransport httpTransport = new HttpTransport(secondaries, executor);
        ReplicationCoordinator coordinator = new ReplicationCoordinator(httpTransport, nodeId, List.copyOf(secondaries.keySet()));
        MasterApplication masterApplication = new MasterApplication(new MasterNode(coordinator));

        HttpServer server = masterApplication.start(HttpSupport.readPort("8080"));
        log.info("Master {} listening on port {}, secondaries {}", nodeId, server.getAddress().getPort(), secondaryUrls);
    }

    /**
     * Starts serving on the given port (0 picks a free one) and returns the server, so tests can read the port and stop it
     */
    public HttpServer start(int port) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress(port), 0);
        server.createContext("/messages", this::handleMessages);

        /* HTTP requests can run on different threads at once: a w=3 POST waiting for a slow secondary
           must not hold up a w=1 POST or a GET */
        server.setExecutor(Executors.newCachedThreadPool());
        server.start();
        return server;
    }

    private void handleMessages(HttpExchange exchange) throws IOException {
        switch (exchange.getRequestMethod().toUpperCase()) {
            case "POST" -> handlePost(exchange);
            case "GET" -> handleGet(exchange);
            default -> HttpSupport.sendPlainText(exchange, 405, "Method Not Allowed");
        }
    }

    private void handlePost(HttpExchange exchange) throws IOException {
        long start = System.nanoTime();
        String body = HttpSupport.readRequestBody(exchange);
        String text;
        int w;
        try {
            JsonObject json = HttpSupport.parseBody(body);
            text = json.get("message").getAsString();
            w = HttpSupport.parseWriteConcern(json, masterNode.maxWriteConcern());
        }
        catch (IllegalArgumentException | JsonParseException e) {
            /* Same "-> status after" shape as the 201 and 502 lines, so one grep finds every outcome */
            log.info("POST /messages -> 400 after {}ms: {}", elapsedMs(start), e.getMessage());
            HttpSupport.sendPlainText(exchange, 400, "Invalid request body: " + e.getMessage());
            return;
        }
        log.info("POST /messages received, w={}", w);

        Message message;
        try {
            message = masterNode.appendMsg(text, w);
        }
        catch (IllegalArgumentException e) {
            /* Safety net: the node validates w too; if the two checks ever disagree, it is still the client's input */
            log.info("POST /messages w={} -> 400 after {}ms, rejected by the node: {}", w, elapsedMs(start), e.getMessage());
            HttpSupport.sendPlainText(exchange, 400, "Invalid request: " + e.getMessage());
            return;
        }
        catch (ReplicationException e) {
            /* Not rolled back: the message stays on the master and on any secondary that got it (design doc, 7d) */
            /* One line, no stack trace: the coordinator already logged each failed secondary with its cause */
            log.warn("POST /messages w={} -> 502 after {}ms: {}", w, elapsedMs(start), e.getMessage());
            HttpSupport.sendPlainText(exchange, 502, "Replication failed: " + e.getMessage());
            return;
        }
        catch (RuntimeException e) {
            log.error("Unexpected error while handling POST /messages", e);
            HttpSupport.sendPlainText(exchange, 500, "Unexpected error");
            return;
        }

        log.info("POST /messages id={} w={} -> 201 after {}ms", message.getId(), w, elapsedMs(start));
        HttpSupport.sendJson(exchange, 201, message.toJson().toString());
    }

    private static long elapsedMs(long startNanos) {
        return (System.nanoTime() - startNanos) / 1_000_000;
    }

    private void handleGet(HttpExchange exchange) throws IOException {
        HttpSupport.sendJson(exchange, 200, HttpSupport.toJsonArray(masterNode.listMsgs()));
    }
}
