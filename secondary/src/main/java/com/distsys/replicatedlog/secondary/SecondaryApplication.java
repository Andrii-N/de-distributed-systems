package com.distsys.replicatedlog.secondary;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.concurrent.Executors;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;

import com.distsys.replicatedlog.common.DelayRange;
import com.distsys.replicatedlog.common.HttpSupport;
import com.distsys.replicatedlog.common.Message;
import com.distsys.replicatedlog.secondary.SecondaryNode.ReceiveOutcome;
import com.google.gson.JsonElement;
import com.google.gson.JsonParseException;
import com.google.gson.JsonParser;

/**
 * Secondary application HTTP adapter of the replicated log.
 * Replication logic transfered to {@link SecondaryNode}
 * Exposes:
 *  - POST /replicate : internal endpoint called by the master to replicate a message.
 *  - GET  /messages   : returns every message replicated so far, in order.
 */
public class SecondaryApplication {

    private static final Logger log = LoggerFactory.getLogger(SecondaryApplication.class);

    private final SecondaryNode node;
    
    public SecondaryApplication(SecondaryNode node) {
        this.node = node;
    }

    public static void main (String[] args) throws IOException {
        String nodeId = HttpSupport.readNodeId("secondary");
        DelayRange delay = HttpSupport.readDelayRange("5000");
        SecondaryApplication app = new SecondaryApplication(new SecondaryNode(nodeId, delay));
        int port = HttpSupport.readPort("8080");

        app.start(port);
    }

    public HttpServer start(int port) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress(port), 0);
        server.createContext("/replicate", this::handleReplicate);
        server.createContext("/messages", this::handleGetMessages);
        
        /* HTTP requests can run on different threads at once */
        server.setExecutor(Executors.newCachedThreadPool());
        
        server.start();
        
        log.info("Secondary {} listening on port {} (replication delay {})", node.getNodeId(), server.getAddress().getPort(), node.describeReplicationDelay());
        return server; 
    }

    private void handleGetMessages(HttpExchange exchange) throws IOException {
        if(!("GET".equalsIgnoreCase(exchange.getRequestMethod()))) {
            HttpSupport.sendPlainText(exchange, 405, "Method not allowed");
            return;
        }

        /* One snapshot for both the log and the body, so they can't disagree */
        List<Message> snapshot = node.listMsgs();

        log.debug("Returning {} replicated message(s)", snapshot.size());
        HttpSupport.sendJson(exchange, 200, HttpSupport.toJsonArray(snapshot));
    }

    private void handleReplicate(HttpExchange exchange) throws IOException {
        if(!("POST".equalsIgnoreCase(exchange.getRequestMethod()))) {
            HttpSupport.sendPlainText(exchange, 405, "Method not allowed");
            return;
        }
        String body = HttpSupport.readRequestBody(exchange);
        Message message;
        try {
            JsonElement parsed = JsonParser.parseString(body);
            /* Checked here: getAsJsonObject on an array or a string throws IllegalStateException, which used to end up as 503 */
            if (!parsed.isJsonObject()) {
                throw new IllegalArgumentException("Request body must be a JSON object, got: " + parsed);
            }
            message = Message.fromJson(parsed.getAsJsonObject());
        }
        catch (JsonParseException | IllegalArgumentException e) {
            /* WARN: only the master calls this endpoint, so an invalid body means a bug or a stranger, never a user typo */
            log.warn("{} POST /replicate -> 400: {}", node.getNodeId(), e.getMessage());
            HttpSupport.sendPlainText(exchange, 400, "Invalid request body: " + e.getMessage());
            return;
        }
        catch(RuntimeException e) {
            log.error("Unexpected error while handling POST /replicate", e);
            HttpSupport.sendPlainText(exchange, 503, "Server unavailable: " + e.getMessage());
            return;
        }

        ReceiveOutcome outcome;
        try {
            outcome = node.receiveMessage(message);
        }
        catch (RuntimeException e) {
            /* E.g. the delay was interrupted: the delay runs before storing, so the message was NOT stored
               and must not be acked. Answer instead of leaving the master waiting for its client timeout */
            log.error("{} failed to receive message id={}", node.getNodeId(), message.getId(), e);
            HttpSupport.sendPlainText(exchange, 503, "Message id=" + message.getId() + " was not stored: " + e.getMessage());
            return;
        }

        /* The ack: sent for every outcome, duplicates included (ack on receipt, design doc section 8) */
        HttpSupport.sendJson(exchange, 200, message.toJson().toString());
        log.info("{} acked id={} ({})", node.getNodeId(), message.getId(), outcome);
    }
}
