package com.scivicslab.gpubroker.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.scivicslab.pojoactor.core.ActorRef;
import com.scivicslab.pojoactor.core.ActorSystem;
import com.sun.net.httpserver.HttpServer;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * The whole client, actors included, against a stand-in broker on a local port (no external service): the broker's job
 * queries can be made slow or never-answering while its {@code POST} stays fast.
 */
@DisplayName("GpuBrokerClient — a slow broker query stops only the poller actor")
class GpuBrokerClientSlowPollTest {

    private ActorSystem system;

    @BeforeEach
    void open() {
        system = new ActorSystem("slow-poll-test", 2);
    }

    @AfterEach
    void close() {
        system.terminate();
    }

    /** A stand-in broker: POST /jobs/{q} answers 202 with {@code job-N}; GET /jobs/{q}/{id} is {@code onGet}. */
    private HttpServer broker(com.sun.net.httpserver.HttpHandler onGet) throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        // The default executor runs every handler on the one dispatcher thread, so a stuck GET would stall the POSTs too:
        // that would be the stand-in broker blocking, not the client.
        server.setExecutor(new ActorExecutor(system));
        ActorRef<Counter> next = system.actorOf("next-job", new Counter());
        server.createContext("/jobs", exchange -> {
            if ("POST".equals(exchange.getRequestMethod())) {
                byte[] id = ("job-" + next.ask(Counter::next).join()).getBytes();
                exchange.sendResponseHeaders(202, id.length);
                exchange.getResponseBody().write(id);
                exchange.close();
            } else {
                onGet.handle(exchange);
            }
        });
        server.start();
        return server;
    }

    private static void answerDone(com.sun.net.httpserver.HttpExchange exchange) throws java.io.IOException {
        byte[] json = "{\"status\":\"DONE\"}".getBytes();
        exchange.sendResponseHeaders(200, json.length);
        exchange.getResponseBody().write(json);
        exchange.close();
    }

    @Test
    void submitAndRecordProgress_whileTheBrokerNeverAnswersAJobQuery() throws Exception {
        Hold release = new Hold();
        Hold queried = new Hold();
        HttpServer server = broker(exchange -> {
            queried.open();
            release.await();   // false only when the test is long over
            answerDone(exchange);   // once released the broker is healthy, so close() can drain every job
        });
        GpuBrokerClient client = new GpuBrokerClient(
                new GpuBrokerHttp("http://127.0.0.1:" + server.getAddress().getPort(), "t", Duration.ofSeconds(60)),
                "t", 50, Duration.ofMillis(50));
        try {
            client.submit("q", new byte[0], "text/plain", Priority.FOREGROUND);   // job-1: its query will hang the poller
            assertTrue(queried.await(), "the poll round never started the stuck query");
            assertTimeoutPreemptively(Duration.ofSeconds(5), () -> {
                for (int i = 0; i < 10; i++) {
                    client.submit("q", new byte[0], "text/plain", Priority.FOREGROUND);
                }
            }, "requestSlot/recordSubmitted must keep progressing while the poller actor is stuck in a query");
        } finally {
            release.open();
            client.close();
            server.stop(0);
        }
    }

    @Test
    void aQueryThatTimesOutIsAskedAgainNextRound_andThenCompletesTheJob() throws Exception {
        ActorRef<Counter> gets = system.actorOf("gets", new Counter());
        Hold stall = new Hold();
        HttpServer server = broker(exchange -> {
            if (gets.ask(Counter::next).join() == 1) {
                stall.await();   // held far past the 200 ms timeout
                exchange.close();
            } else {
                answerDone(exchange);
            }
        });
        GpuBrokerClient client = new GpuBrokerClient(
                new GpuBrokerHttp("http://127.0.0.1:" + server.getAddress().getPort(), "t", Duration.ofMillis(200)),
                "t", 5, Duration.ofMillis(50));
        try {
            JobResult result = client.submitForResult("q", new byte[0], "text/plain", Priority.FOREGROUND)
                    .get(10, TimeUnit.SECONDS);   // the retry after the timed-out round must complete the job
            assertEquals(JobResult.Status.DONE, result.status());
            int asked = gets.ask(Counter::value).join();
            assertTrue(asked >= 2, "asked at least twice: " + asked);
        } finally {
            stall.open();
            client.close();
            server.stop(0);
        }
    }

    @Test
    void theCompletionCallbackOfSubmitStillRuns() throws Exception {
        HttpServer server = broker(GpuBrokerClientSlowPollTest::answerDone);
        GpuBrokerClient client = new GpuBrokerClient(
                new GpuBrokerHttp("http://127.0.0.1:" + server.getAddress().getPort(), "t", Duration.ofSeconds(5)),
                "t", 5, Duration.ofMillis(50));
        ActorRef<java.util.List<JobResult>> seen = system.actorOf("seen", new java.util.ArrayList<JobResult>());
        Hold called = new Hold();
        try {
            client.submit("q", new byte[0], "text/plain", Priority.FOREGROUND, r -> {
                seen.tell(l -> l.add(r)).join();
                called.open();
            });
            assertTrue(called.await(), "the callback never ran");
            assertEquals(JobResult.Status.DONE, seen.ask(l -> l.get(0)).join().status());
        } finally {
            client.close();
            server.stop(0);
        }
    }

    @Test
    void closeWaitsForTheOutstandingJobs_andARepeatedCloseIsHarmless() throws Exception {
        Hold release = new Hold();
        HttpServer server = broker(exchange -> {
            release.await();
            answerDone(exchange);
        });
        GpuBrokerClient client = new GpuBrokerClient(
                new GpuBrokerHttp("http://127.0.0.1:" + server.getAddress().getPort(), "t", Duration.ofSeconds(30)),
                "t", 5, Duration.ofMillis(50));
        try {
            CompletableFuture<JobResult> ended = client.submitForResult("q", new byte[0], "text/plain", Priority.FOREGROUND);
            // close() is a message to the tracker; the job is still out, so it must not have finished when the broker is held
            ActorRef<Object> closer = system.actorOf("closer", new Object());
            CompletableFuture<Void> closed = closer.ask(o -> { client.close(); return (Void) null; }, system.getManagedThreadPool());
            assertTrue(!closed.isDone(), "close() returned while a job was outstanding");
            release.open();
            closed.get(15, TimeUnit.SECONDS);
            assertEquals(JobResult.Status.DONE, ended.get(5, TimeUnit.SECONDS).status());
            client.close();   // a second close changes nothing
            org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,
                    () -> client.submit("q", new byte[0], "text/plain", Priority.FOREGROUND));
        } finally {
            release.open();
            server.stop(0);
        }
    }

    @Test
    void submitForResult_whenThePostFails_returnsAFailedFuture_andGivesTheSlotBack() throws Exception {
        GpuBrokerClient client = new GpuBrokerClient(
                new GpuBrokerHttp("http://127.0.0.1:1", "t", Duration.ofSeconds(1)), "t", 1, Duration.ofMillis(50));
        try {
            for (int i = 0; i < 3; i++) {   // with one slot, a slot that was not given back would park the second call
                CompletableFuture<JobResult> failed = client.submitForResult("q", new byte[0], "text/plain", Priority.FOREGROUND);
                assertTrue(failed.isCompletedExceptionally());
            }
        } finally {
            client.close();
        }
    }
}
