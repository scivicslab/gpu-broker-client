package com.scivicslab.gpubroker.client;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import com.scivicslab.pojoactor.core.ActorRef;
import com.scivicslab.pojoactor.core.ActorSystem;
import com.scivicslab.pojoactor.core.scheduler.Scheduler;

/**
 * Flow-controlled client for {@code quarkus-gpu-broker}'s async submit-then-poll path
 * ({@code POST /jobs/{queueName}}). One instance corresponds to one {@code submitterId}. {@link
 * #submit} blocks the caller while its {@code queueName} already has {@code targetInFlightPerQueue}
 * jobs outstanding, and unblocks as soon as one of them completes -- see
 * {@code FlowControlSdkDesign_260820_oo01}.
 *
 * <p>Owns a private {@link ActorSystem} and a {@link SubmissionTracker} actor that hold all
 * flow-control state; nothing in this class holds a lock, a counter or any other raw
 * concurrency primitive of its own.
 *
 * <p>Because the tracking is in-process, the calling program must stay alive from the first
 * {@link #submit} until {@link #close} returns -- see {@code FlowControlSdkDesign_260820_oo01},
 * "投入元プログラム自身が、投入が終わるまで生き続ける必要がある".
 */
public final class GpuBrokerClient implements AutoCloseable {

    private static final Duration POLL_INTERVAL = Duration.ofSeconds(2);

    private final GpuBrokerHttp http;
    private final ActorRef<SubmissionTracker> tracker;
    private final ActorRef<BrokerPoller> poller;
    private final Scheduler scheduler;

    /**
     * @param baseUrl                 e.g. {@code "http://192.168.5.9:28003"}
     * @param submitterId              sent as {@code X-Submitter-Id} on every request
     * @param targetInFlightPerQueue   how many not-yet-completed jobs {@link #submit} allows per
     *                                 {@code queueName} before it starts blocking; keep this at
     *                                 or below the server's own admission limit for this
     *                                 submitter (see {@code BackgroundJobAdmissionControl_260820_oo01})
     */
    public GpuBrokerClient(String baseUrl, String submitterId, int targetInFlightPerQueue) {
        this(new GpuBrokerHttp(baseUrl, submitterId), submitterId, targetInFlightPerQueue, POLL_INTERVAL);
    }

    /** The wiring, with the broker's HTTP side and the poll interval given: what tests with a stand-in broker use. */
    GpuBrokerClient(GpuBrokerHttp http, String submitterId, int targetInFlightPerQueue, Duration pollInterval) {
        this.http = http;
        ActorSystem system = http.system();
        this.poller = system.actorOf(BrokerPoller.ACTOR, new BrokerPoller(http));
        this.tracker = system.actorOf("submission-tracker", new SubmissionTracker(targetInFlightPerQueue, this::askBroker));
        this.scheduler = new Scheduler();
        scheduler.scheduleWithFixedDelay("poll", tracker, SubmissionTracker::pollOutstanding,
                pollInterval.toMillis(), pollInterval.toMillis(), TimeUnit.MILLISECONDS);
    }

    /**
     * Sends one question to the poller actor and returns at once. The poller's own message asks the broker, which may
     * take as long as the broker's timeout, and then {@code tell}s the answer, or the failure to get one, to the tracker;
     * nothing here waits, so neither the tracker nor the scheduler stops.
     */
    private void askBroker(String queueName, String jobId) {
        poller.tell(p -> {
            JobResult result;
            try {
                result = p.poll(queueName, jobId);
            } catch (RuntimeException e) {
                tracker.tell(t -> t.pollFailed(jobId));
                return;
            }
            tracker.tell(t -> t.polled(queueName, jobId, result));
        });
    }

    /**
     * How many jobs the broker runs at once on {@code queueName} right now ({@code totalSlots} in
     * {@code GET /queues}; {@code 0} if the queue is unknown). Submitting this many at a time keeps
     * every slot busy without queuing behind one's own jobs.
     */
    public int totalSlots(String queueName) {
        return http.totalSlots(queueName);
    }

    /** Submits without a completion callback -- fire-and-forget beyond the flow-control wait. */
    public JobHandle submit(String queueName, byte[] body, String contentType, Priority priority) {
        return submit(queueName, body, contentType, priority, null);
    }

    /**
     * Blocks the calling thread until {@code queueName} has room (see the class Javadoc), then
     * submits. {@code onComplete}, if given, runs on {@link SubmissionTracker}'s actor thread
     * once the job reaches {@code DONE}/{@code FAILED} -- keep it quick and non-blocking, the
     * same way any actor message handler should be.
     */
    public JobHandle submit(String queueName, byte[] body, String contentType, Priority priority,
                             Consumer<JobResult> onComplete) {
        awaitSlot(queueName);
        String jobId = post(queueName, body, contentType, priority);
        tracker.tell(t -> t.recordSubmitted(queueName, jobId, onComplete));
        return new JobHandle(jobId, queueName);
    }

    /**
     * As {@link #submit}, but the end of the job is a future instead of a callback: it completes with the job's result
     * (whatever its status) when the job reaches {@code DONE}/{@code FAILED}, so the caller continues with
     * {@code thenApply}/{@code thenCompose} or joins it. The future is made and completed by {@link SubmissionTracker}'s
     * own messages. The wait for room in the queue is the same as {@link #submit}'s; when that wait or the POST itself
     * fails (a closed client included), the returned future is already failed with that exception.
     */
    public CompletableFuture<JobResult> submitForResult(String queueName, byte[] body, String contentType,
                                                         Priority priority) {
        String jobId;
        try {
            awaitSlot(queueName);
            jobId = post(queueName, body, contentType, priority);
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
        return tracker.ask(t -> t.recordSubmitted(queueName, jobId)).join();
    }

    /** Waits for a slot in {@code queueName}; throws {@link IllegalStateException} when the client is closed. */
    private void awaitSlot(String queueName) {
        if (!http.system().isAlive()) {
            throw new IllegalStateException("GpuBrokerClient is closed");
        }
        try {
            tracker.ask(t -> t.requestSlot(queueName)).join().join();
        } catch (CompletionException e) {
            if (e.getCause() instanceof IllegalStateException closed) {
                throw closed;
            }
            throw e;
        }
    }

    /** Posts the job; when that fails, the slot taken for it is given back, so that failures do not park every later submit. */
    private String post(String queueName, byte[] body, String contentType, Priority priority) {
        try {
            return http.postJob(queueName, body, contentType, priority);
        } catch (RuntimeException e) {
            // No job exists for pollOutstanding to complete, so nothing else would ever free the slot reserved by
            // awaitSlot; give it back here.
            tracker.tell(t -> t.releaseSlot(queueName));
            throw e;
        }
    }

    /**
     * Stops accepting new {@link #submit} calls, then waits until every outstanding job has
     * reached {@code DONE}/{@code FAILED} (a future the tracker completes), then shuts down the poller and the actor
     * system. A second call, once the first has finished, is a no-op.
     */
    @Override
    public void close() {
        if (!http.system().isAlive()) {
            return;
        }
        tracker.ask(SubmissionTracker::close).join().join();
        scheduler.close();
        http.close();
    }
}
