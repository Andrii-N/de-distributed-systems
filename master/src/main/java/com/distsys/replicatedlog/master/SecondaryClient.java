package com.distsys.replicatedlog.master;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.distsys.replicatedlog.common.Message;
import com.distsys.replicatedlog.common.ReplicationException;

/**
 * Client-side view of one secondary node: knows how to replicate a single
 * message to it and wait for its ack
 */
public final class SecondaryClient {

    private static final Logger log = LoggerFactory.getLogger(SecondaryClient.class);

    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(60);

    /* Logical node id (e.g. "secondary1"), not the URL */
    private final String name;
    private final URI replicateUri;
    private final HttpClient httpClient;   
    
    public SecondaryClient(String name, String baseUrl, HttpClient httpClient) {
        this.name = name;
        this.replicateUri = URI.create(baseUrl + "/replicate");
        this.httpClient = httpClient;
    }

    /**
     * Sends the message to this secondary and blocks until it acks (HTTP 200).
     */
    public void replicate(Message message) {
        HttpRequest request = HttpRequest.newBuilder(replicateUri)
                .timeout(REQUEST_TIMEOUT)
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(message.toJson().toString()))
                .build();

        log.info("id={} dispatching to {} ({})", message.getId(), name, replicateUri);

        /* No error logs here: the coordinator logs every failure once, with timing. The exception message
           carries the root cause, e.g. UnresolvedAddressException when a container is stopped */
        try {
            HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
            if (response.statusCode() != 200) {
                throw new ReplicationException("Message id=" + message.getId() + ": " + name + " responded "
                        + response.statusCode() + " " + response.body());
            }
            log.debug("id={} HTTP 200 from {}", message.getId(), name);
        }
        catch (IOException e) {
            throw new ReplicationException("Message id=" + message.getId() + " not delivered to " + name + ": " + rootCause(e), e);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ReplicationException("Message id=" + message.getId() + " to " + name + ": interrupted while waiting for the ack", e);
        }
    }

    /* "ConnectException <- UnresolvedAddressException": java.net exceptions often have a null message, the class names say it all */
    private static String rootCause(Throwable e) {
        StringBuilder chain = new StringBuilder();
        for (Throwable t = e; t != null; t = t.getCause()) {
            if (!chain.isEmpty()) {
                chain.append(" <- ");
            }
            chain.append(t.getClass().getSimpleName());
            if (t.getMessage() != null) {
                chain.append(" (").append(t.getMessage()).append(')');
            }
        }
        return chain.toString();
    }
}
