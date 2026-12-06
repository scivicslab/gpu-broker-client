package com.scivicslab.gpubroker.client;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Instant;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * The only class in this package that speaks HTTP to {@code quarkus-gpu-broker}'s async path
 * ({@code POST /jobs/{queueName}}, {@code GET /jobs/{queueName}/{jobId}}). Stateless beyond its
 * {@code baseUrl}/{@code submitterId} -- safe to call from {@link GpuBrokerClient#submit} (the
 * caller's own thread) and from {@link BrokerPoller} (that actor's own
 * mailbox thread) alike.
 */
final class GpuBrokerHttp implements JobResultPoller {

    private final String baseUrl;
    private final String submitterId;
    /** The longest one question about a job may take, connect and body included; past it the question fails and is asked again later. */
    static final java.time.Duration POLL_TIMEOUT = java.time.Duration.ofSeconds(10);

    private final java.time.Duration pollTimeout;
    private final HttpClient httpClient;
    private final ObjectMapper objectMapper = new ObjectMapper();

    GpuBrokerHttp(String baseUrl, String submitterId) {
        this(baseUrl, submitterId, POLL_TIMEOUT);
    }

    GpuBrokerHttp(String baseUrl, String submitterId, java.time.Duration pollTimeout) {
        this.baseUrl = baseUrl;
        this.submitterId = submitterId;
        this.pollTimeout = pollTimeout;
        this.httpClient = HttpClient.newBuilder().connectTimeout(pollTimeout).build();
    }

    /** Returns the new {@code jobId}. Throws {@link GpuBrokerClientException} on anything but {@code 202}. */
    String postJob(String queueName, byte[] body, String contentType, Priority priority) {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + "/jobs/" + queueName))
                .header("Content-Type", contentType)
                .header("X-Job-Priority", priority.headerValue())
                .header("X-Submitter-Id", submitterId)
                .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                .build();
        HttpResponse<String> response = send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() == 429) {
            throw new GpuBrokerClientException(
                    "gpu-broker rejected submission to " + queueName + " (429: over the server's admission limit for " + submitterId + ")");
        }
        if (response.statusCode() != 202) {
            throw new GpuBrokerClientException(
                    "unexpected status " + response.statusCode() + " from POST /jobs/" + queueName);
        }
        return response.body();
    }

    /**
     * How many jobs the broker can run at once on {@code queueName}: the {@code totalSlots} of that
     * queue in {@code GET /queues} (the sum over its endpoints). {@code 0} when the broker lists no
     * such queue. A caller that wants to keep every slot busy without queuing behind itself submits
     * this many jobs at a time.
     */
    public int totalSlots(String queueName) {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + "/queues"))
                .GET()
                .build();
        HttpResponse<String> response = send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() != 200) {
            throw new GpuBrokerClientException(
                    "unexpected status " + response.statusCode() + " from GET /queues");
        }
        return parseTotalSlots(response.body(), queueName);
    }

    /** Reads {@code totalSlots} of the queue named {@code queueName} out of a {@code GET /queues} body;
     *  {@code 0} if the queue is absent. Package-private so it is unit-testable without HTTP. */
    int parseTotalSlots(String queuesJson, String queueName) {
        try {
            for (JsonNode queue : objectMapper.readTree(queuesJson)) {
                if (queueName.equals(queue.path("name").asText())) {
                    return queue.path("totalSlots").asInt(0);
                }
            }
            return 0;
        } catch (IOException e) {
            throw new GpuBrokerClientException("malformed GET /queues body", e);
        }
    }

    /**
     * Returns {@link JobResult#unknown()} for a {@code 404}: the broker has no such job. The broker
     * registers a job before it answers the {@code POST}, so a 404 is never "not yet" -- it means the
     * job was lost (a broker that restarted without its jobs, or one that expired the job).
     */
    @Override
    public JobResult getJobResult(String queueName, String jobId) {
        HttpRequest request = HttpRequest.newBuilder()
                .uri(URI.create(baseUrl + "/jobs/" + queueName + "/" + jobId))
                .timeout(pollTimeout)
                .GET()
                .build();
        HttpResponse<byte[]> response = sendWithin(request, HttpResponse.BodyHandlers.ofByteArray());
        if (response.statusCode() == 404) {
            return JobResult.unknown();
        }
        if (response.statusCode() != 200) {
            throw new GpuBrokerClientException(
                    "unexpected status " + response.statusCode() + " from GET /jobs/" + queueName + "/" + jobId);
        }
        return parseJobResult(response.body());
    }

    private JobResult parseJobResult(byte[] responseBody) {
        try {
            JsonNode node = objectMapper.readTree(responseBody);
            JobResult.Status status = JobResult.Status.valueOf(node.path("status").asText());
            JsonNode bodyNode = node.path("body");
            byte[] body = bodyNode.isMissingNode() || bodyNode.isNull() ? null : bodyNode.binaryValue();
            String contentType = node.path("contentType").isMissingNode() ? null : node.path("contentType").asText(null);
            String error = node.path("error").isMissingNode() ? null : node.path("error").asText(null);
            JsonNode createdAtNode = node.path("createdAt");
            Instant createdAt = createdAtNode.isMissingNode() || createdAtNode.isNull()
                    ? null : Instant.parse(createdAtNode.asText());
            return new JobResult(status, body, contentType, error, createdAt);
        } catch (IOException e) {
            throw new GpuBrokerClientException("malformed JobResult JSON", e);
        }
    }

    /**
     * Like {@link #send}, but the whole answer, body included, must be in within {@link #pollTimeout}: a request
     * timeout alone does not bound the reading of the body.
     */
    private <T> HttpResponse<T> sendWithin(HttpRequest request, HttpResponse.BodyHandler<T> bodyHandler) {
        // The future is the JDK client's own, joined on the spot with a deadline; nothing of ours runs behind it.
        var pending = httpClient.sendAsync(request, bodyHandler);
        try {
            return pending.get(pollTimeout.toMillis(), java.util.concurrent.TimeUnit.MILLISECONDS);
        } catch (java.util.concurrent.TimeoutException e) {
            pending.cancel(true);
            throw new GpuBrokerClientException(request.method() + " " + request.uri() + " timed out after " + pollTimeout, e);
        } catch (java.util.concurrent.ExecutionException e) {
            throw new GpuBrokerClientException(request.method() + " " + request.uri() + " failed", e.getCause());
        } catch (InterruptedException e) {
            pending.cancel(true);
            Thread.currentThread().interrupt();
            throw new GpuBrokerClientException(request.method() + " " + request.uri() + " interrupted", e);
        }
    }

    private <T> HttpResponse<T> send(HttpRequest request, HttpResponse.BodyHandler<T> bodyHandler) {
        try {
            return httpClient.send(request, bodyHandler);
        } catch (IOException e) {
            throw new GpuBrokerClientException(request.method() + " " + request.uri() + " failed", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new GpuBrokerClientException(request.method() + " " + request.uri() + " interrupted", e);
        }
    }
}
