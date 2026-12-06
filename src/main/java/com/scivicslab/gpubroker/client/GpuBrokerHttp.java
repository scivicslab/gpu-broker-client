package com.scivicslab.gpubroker.client;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import com.scivicslab.pojoactor.core.ActorRef;
import com.scivicslab.pojoactor.core.ActorSystem;
import com.scivicslab.pojoactor.core.scheduler.Scheduler;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * The only class in this package that speaks HTTP to {@code quarkus-gpu-broker}'s async path
 * ({@code POST /jobs/{queueName}}, {@code GET /jobs/{queueName}/{jobId}}). Stateless beyond its
 * {@code baseUrl}/{@code submitterId} -- safe to call from {@link GpuBrokerClient#submit} (the
 * caller's own thread) and from {@link BrokerPoller} (that actor's own
 * mailbox thread) alike.
 */
final class GpuBrokerHttp implements JobResultPoller, AutoCloseable {

    private final String baseUrl;
    private final String submitterId;
    /** The longest one question about a job may take, connect and body included; past it the question fails and is asked again later. */
    static final java.time.Duration POLL_TIMEOUT = java.time.Duration.ofSeconds(10);

    private final java.time.Duration pollTimeout;
    private final HttpClient httpClient;
    /** The actor system every exchange runs in, and that {@link GpuBrokerClient} builds its own actors in. */
    private final ActorSystem system;
    /** Sends each exchange's deadline to its {@link Deadline} actor. */
    private final Scheduler deadlines = new Scheduler(1);
    private final ObjectMapper objectMapper = new ObjectMapper();

    GpuBrokerHttp(String baseUrl, String submitterId) {
        this(baseUrl, submitterId, POLL_TIMEOUT);
    }

    GpuBrokerHttp(String baseUrl, String submitterId, java.time.Duration pollTimeout) {
        this.baseUrl = baseUrl;
        this.submitterId = submitterId;
        this.pollTimeout = pollTimeout;
        this.system = new ActorSystem("gpu-broker-client-" + submitterId);
        // The client's own work runs on the system's managed pool, so the JDK builds no pool of real threads behind our back.
        this.httpClient = HttpClient.newBuilder().connectTimeout(pollTimeout).executor(system.getManagedThreadPool()).build();
    }

    ActorSystem system() {
        return system;
    }

    /** Ends the deadlines and the actor system; calls after this fail. */
    @Override
    public void close() {
        deadlines.close();
        system.terminate();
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
        Answer response = send(request, false);
        if (response.status() == 429) {
            throw new GpuBrokerClientException(
                    "gpu-broker rejected submission to " + queueName + " (429: over the server's admission limit for " + submitterId + ")");
        }
        if (response.status() != 202) {
            throw new GpuBrokerClientException(
                    "unexpected status " + response.status() + " from POST /jobs/" + queueName);
        }
        return new String(response.body(), StandardCharsets.UTF_8);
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
        Answer response = send(request, false);
        if (response.status() != 200) {
            throw new GpuBrokerClientException(
                    "unexpected status " + response.status() + " from GET /queues");
        }
        return parseTotalSlots(new String(response.body(), StandardCharsets.UTF_8), queueName);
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
        Answer response = send(request, true);
        if (response.status() == 404) {
            return JobResult.unknown();
        }
        if (response.status() != 200) {
            throw new GpuBrokerClientException(
                    "unexpected status " + response.status() + " from GET /jobs/" + queueName + "/" + jobId);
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

    /** What came back: the status and the whole body. */
    private record Answer(int status, byte[] body) {
    }

    /**
     * One request and its whole answer. It runs as an {@code askNow} on an actor made for it, which gives it a virtual thread of its own to wait on the network; a
     * {@code bounded} one must be in, body included, within {@link #pollTimeout}. The limit is a message the Scheduler sends,
     * when the time comes, to a second actor, which closes the body stream: that ends a read the server has stalled, which a
     * request timeout alone does not.
     */
    private Answer send(HttpRequest request, boolean bounded) {
        String name = "http-" + UUID.randomUUID();
        ActorRef<Exchange> exchange = system.actorOf(name, new Exchange(httpClient, request, pollTimeout));
        ActorRef<Deadline> deadline = system.actorOf(name + "-deadline", new Deadline());
        String task = bounded
                ? deadlines.scheduleOnce(name, deadline, Deadline::expire, pollTimeout.toMillis(), TimeUnit.MILLISECONDS)
                : null;
        try {
            return exchange.askNow(e -> e.run(deadline)).get();
        } catch (ExecutionException e) {
            if (e.getCause() instanceof RuntimeException failure) {
                throw failure;
            }
            throw new GpuBrokerClientException(request.method() + " " + request.uri() + " failed", e.getCause());
        } catch (InterruptedException e) {
            deadline.tell(Deadline::expire);
            Thread.currentThread().interrupt();
            throw new GpuBrokerClientException(request.method() + " " + request.uri() + " interrupted", e);
        } finally {
            if (task != null) {
                deadlines.cancelTask(task);
            }
            system.removeActor(name);
            system.removeActor(name + "-deadline");
        }
    }

    /** One request: sends it and reads the answer. A plain POJO; its {@code askNow} turn waits on the network, on a virtual thread. */
    private static final class Exchange {
        private final HttpClient client;
        private final HttpRequest request;
        private final java.time.Duration limit;

        Exchange(HttpClient client, HttpRequest request, java.time.Duration limit) {
            this.client = client;
            this.request = request;
            this.limit = limit;
        }

        Answer run(ActorRef<Deadline> deadline) {
            HttpResponse<InputStream> response;
            try {
                response = client.send(request, HttpResponse.BodyHandlers.ofInputStream());
            } catch (HttpTimeoutException e) {
                throw timedOut(e);
            } catch (IOException e) {
                throw new GpuBrokerClientException(request.method() + " " + request.uri() + " failed", e);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new GpuBrokerClientException(request.method() + " " + request.uri() + " interrupted", e);
            }
            try (InputStream body = response.body()) {
                deadline.tell(d -> d.bodyOpened(body));
                byte[] bytes = null;
                IOException readFailure = null;
                try {
                    bytes = body.readAllBytes();
                } catch (IOException e) {
                    readFailure = e;
                }
                if (deadline.ask(Deadline::expired).join()) {
                    throw timedOut(readFailure);
                }
                if (readFailure != null) {
                    throw new GpuBrokerClientException(request.method() + " " + request.uri() + " failed", readFailure);
                }
                return new Answer(response.statusCode(), bytes);
            } catch (IOException e) {
                throw new GpuBrokerClientException(request.method() + " " + request.uri() + " failed", e);
            }
        }

        private GpuBrokerClientException timedOut(Throwable cause) {
            return new GpuBrokerClientException(request.method() + " " + request.uri() + " timed out after " + limit, cause);
        }
    }

    /** The limit of one request: remembers the body stream once it is open, and closes it when the time is up. */
    private static final class Deadline {
        private InputStream body;
        private boolean expired;

        void bodyOpened(InputStream opened) {
            body = opened;
            if (expired) {
                close(opened);
            }
        }

        void expire() {
            expired = true;
            if (body != null) {
                close(body);
            }
        }

        boolean expired() {
            return expired;
        }

        private static void close(InputStream stream) {
            try {
                stream.close();
            } catch (IOException e) {
                // the read it was meant to stop has ended by itself
            }
        }
    }
}
