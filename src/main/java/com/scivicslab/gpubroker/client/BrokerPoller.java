package com.scivicslab.gpubroker.client;

/**
 * Asks the broker for one job's result. A plain POJO hosted as an actor of its own ({@link GpuBrokerClient}), so that the
 * HTTP question, which may take as long as the broker's timeout, stops only this actor's mailbox and never
 * {@link SubmissionTracker}'s.
 *
 * <p>A leaf: it holds no actor and no future, and asks no actor. Messages are sent with {@code tell}/{@code ask} only;
 * {@code tellNow}/{@code askNow} are not used on it, because they would run the question on the caller's thread and
 * overtake the questions already waiting. The caller never waits on the answer: the message it {@code tell}s this actor
 * asks the broker (the actor's own virtual thread may block on that) and {@code tell}s the result to the tracker. A
 * question that cannot be answered (broker unreachable, slow beyond {@link GpuBrokerHttp#POLL_TIMEOUT}, or a status
 * that is not 200/404) is reported to the tracker as a failure; the tracker asks again in its next round.</p>
 */
final class BrokerPoller {

    /** The name of the actor in {@link GpuBrokerClient}'s system. */
    static final String ACTOR = "broker-poller";

    private final JobResultPoller poller;

    BrokerPoller(JobResultPoller poller) {
        this.poller = poller;
    }

    /** @throws GpuBrokerClientException when the broker cannot be asked or does not answer in time */
    JobResult poll(String queueName, String jobId) {
        return poller.getJobResult(queueName, jobId);
    }
}
