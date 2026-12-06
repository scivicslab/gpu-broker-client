package com.scivicslab.gpubroker.client;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.function.Consumer;
import java.util.function.Supplier;

/**
 * Counts each {@code queueName}'s not-yet-completed jobs and hands out admission, wrapped as a
 * single POJO-actor so that {@link #requestSlot}, {@link #recordSubmitted}, {@link
 * #pollOutstanding}, and the broker's answers are serialized through one mailbox -- no lock, no
 * counter object, no shared mutable collection touched from more than one thread. See
 * {@code FlowControlSdkDesign_260820_oo01}.
 *
 * <p>Holds no {@code ActorRef}/{@code ActorSystem} of its own and makes no call that can wait: the
 * question to the broker is a {@link PollRequest} passed in at construction, which hands it to the {@link BrokerPoller}
 * actor, and the answer comes back as a message.
 */
final class SubmissionTracker {

    private final int targetPerQueue;
    private final PollRequest request;

    private final Map<String, Integer> inFlight = new HashMap<>();
    private final Map<String, Deque<CompletableFuture<Void>>> waiting = new HashMap<>();
    /** Per job, the future of its end: created by {@link #recordSubmitted} and completed by {@link #polled}, both messages of this actor. */
    private final Map<String, Map<String, CompletableFuture<JobResult>>> outstanding = new HashMap<>();

    /** Set by {@link #close}: no slot is handed out after it. */
    private boolean closed;
    /** The end of {@link #close}: completed, by a message of this actor, when no slot is held any more. */
    private CompletableFuture<Void> drained;

    /** How long the broker may answer 404 for a job before the job is reported {@link JobResult.Status#FAILED}. */
    static final Duration DEFAULT_LOST_AFTER = Duration.ofMinutes(2);

    private final Duration lostAfter;
    private final Supplier<Instant> clock;
    /** When each job was first answered 404; cleared the moment the broker knows the job again. */
    private final Map<String, Instant> firstMissing = new HashMap<>();

    /** The jobs that have a question out to the broker; none is asked a second time until it is answered or fails. */
    private final java.util.Set<String> asking = new java.util.HashSet<>();

    /**
     * How the host sends one question to the broker, without waiting for the answer; the answer is to come back to
     * {@link #polled} or {@link #pollFailed}.
     */
    @FunctionalInterface
    interface PollRequest {
        void ask(String queueName, String jobId);
    }

    SubmissionTracker(int targetPerQueue, PollRequest request) {
        this(targetPerQueue, request, DEFAULT_LOST_AFTER, Instant::now);
    }

    SubmissionTracker(int targetPerQueue, PollRequest request, Duration lostAfter, Supplier<Instant> clock) {
        this.targetPerQueue = targetPerQueue;
        this.request = request;
        this.lostAfter = lostAfter;
        this.clock = clock;
    }

    /**
     * Reserves a slot for {@code queueName} if it is still under {@link #targetPerQueue}, or
     * parks the caller behind a not-yet-completed future otherwise. Never blocks -- the
     * returned future is what the caller (on its own thread, outside this actor) blocks on.
     */
    CompletableFuture<Void> requestSlot(String queueName) {
        if (closed) {
            return CompletableFuture.failedFuture(new IllegalStateException("GpuBrokerClient is closed"));
        }
        int current = inFlight.getOrDefault(queueName, 0);
        if (current < targetPerQueue) {
            inFlight.put(queueName, current + 1);
            return CompletableFuture.completedFuture(null);
        }
        CompletableFuture<Void> future = new CompletableFuture<>();
        waiting.computeIfAbsent(queueName, k -> new ArrayDeque<>()).addLast(future);
        return future;
    }

    /** Registers a just-submitted {@code jobId} for {@link #pollOutstanding} to track. */
    CompletableFuture<JobResult> recordSubmitted(String queueName, String jobId) {
        CompletableFuture<JobResult> ended = new CompletableFuture<>();
        outstanding.computeIfAbsent(queueName, k -> new LinkedHashMap<>()).put(jobId, ended);
        return ended;
    }

    /** As {@link #recordSubmitted(String, String)}, with {@code onComplete} (if any) run, in this actor, when the job ends. */
    void recordSubmitted(String queueName, String jobId, Consumer<JobResult> onComplete) {
        CompletableFuture<JobResult> ended = recordSubmitted(queueName, jobId);
        if (onComplete != null) {
            ended.thenAccept(onComplete);
        }
    }

    /**
     * Scheduled periodically (see {@link GpuBrokerClient}'s constructor) against this actor, so it runs serialized with
     * {@link #requestSlot}/{@link #recordSubmitted} like every other message. It asks no one and waits for nothing: for
     * each still-outstanding job that has no question out already, it hands a {@link PollRequest} to the host, which
     * sends the question to the {@link BrokerPoller} actor. The answer comes back as a {@link #polled} or {@link
     * #pollFailed} message. A slow broker therefore stops the poller actor only, and a job is never asked twice at once.
     */
    void pollOutstanding() {
        for (Map.Entry<String, Map<String, CompletableFuture<JobResult>>> queueEntry : outstanding.entrySet()) {
            for (String jobId : queueEntry.getValue().keySet()) {
                if (asking.add(jobId)) {
                    request.ask(queueEntry.getKey(), jobId);
                }
            }
        }
    }

    /**
     * The broker answered the question about {@code jobId}. A job that has reached {@code DONE}/{@code FAILED} is
     * reported to its completion callback (if any) and its slot is released; a job answered 404 for {@code lostAfter}
     * is reported {@link JobResult.Status#FAILED}; a pending one is asked again next round.
     */
    void polled(String queueName, String jobId, JobResult result) {
        asking.remove(jobId);
        Map<String, CompletableFuture<JobResult>> jobs = outstanding.get(queueName);
        if (jobs == null || !jobs.containsKey(jobId)) {
            return;   // completed or dropped while the question was out
        }
        if (result.status() == JobResult.Status.UNKNOWN) {
            Instant since = firstMissing.computeIfAbsent(jobId, id -> clock.get());
            if (Duration.between(since, clock.get()).compareTo(lostAfter) < 0) {
                return;
            }
            result = new JobResult(JobResult.Status.FAILED, null, null,
                    "the broker no longer has job " + jobId + " (HTTP 404 for "
                            + lostAfter.toSeconds() + " seconds or more)", null);
        }
        if (result.status() == JobResult.Status.PENDING) {
            firstMissing.remove(jobId);
            return;
        }
        firstMissing.remove(jobId);
        CompletableFuture<JobResult> ended = jobs.remove(jobId);
        if (ended != null) {
            ended.complete(result);
        }
        releaseSlot(queueName);
    }

    /** The question about {@code jobId} got no answer (broker unreachable, or too slow): keep the job, ask again next round. */
    void pollFailed(String jobId) {
        asking.remove(jobId);
    }

    /**
     * Hands the freed slot directly to the oldest waiter, if any; otherwise lowers the count.
     * Called from {@link #pollOutstanding} when a job completes, and from {@link GpuBrokerClient#submit}
     * when the POST after {@link #requestSlot} fails and the reserved slot has no job to complete it.
     */
    void releaseSlot(String queueName) {
        Deque<CompletableFuture<Void>> queueWaiting = waiting.get(queueName);
        if (queueWaiting != null && !queueWaiting.isEmpty()) {
            queueWaiting.pollFirst().complete(null);
            return;
        }
        inFlight.merge(queueName, -1, Integer::sum);
        completeDrainIfDone();
    }

    /**
     * Refuses every later {@link #requestSlot}, and returns the future that is completed when every slot held has been
     * given back, that is, when every submitted job has ended.
     */
    CompletableFuture<Void> close() {
        closed = true;
        if (drained == null) {
            drained = new CompletableFuture<>();
        }
        completeDrainIfDone();
        return drained;
    }

    private void completeDrainIfDone() {
        if (drained != null && inFlight.values().stream().allMatch(n -> n <= 0)) {
            drained.complete(null);
        }
    }

    /** Whether every {@code queueName} has zero outstanding jobs and zero waiters. See {@link GpuBrokerClient#close}. */
    boolean isDrained() {
        return outstanding.values().stream().allMatch(Map::isEmpty)
                && waiting.values().stream().allMatch(Deque::isEmpty);
    }
}
