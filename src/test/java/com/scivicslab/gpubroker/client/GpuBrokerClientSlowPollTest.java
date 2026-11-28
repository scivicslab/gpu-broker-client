package com.scivicslab.gpubroker.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;

import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * The whole client, actors included, against a stand-in broker on a local port (no external service): the broker's job
 * queries can be made slow or never-answering while its {@code POST} stays fast.
 */
@DisplayName("GpuBrokerClient — a slow broker query stops only the poller actor")
class GpuBrokerClientSlowPollTest {

    /** A stand-in broker: POST /jobs/{q} answers 202 with {@code job-N}; GET /jobs/{q}/{id} is {@code onGet}. */
    private static HttpServer broker(com.sun.net.httpserver.HttpHandler onGet) throws Exception {
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        // The default executor runs every handler on the one dispatcher thread, so a stuck GET would stall the POSTs too:
        // that would be the stand-in broker blocking, not the client.
        server.setExecutor(java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor());
        AtomicInteger next = new AtomicInteger();
        server.createContext("/jobs", exchange -> {
            if ("POST".equals(exchange.getRequestMethod())) {
                byte[] id = ("job-" + next.incrementAndGet()).getBytes();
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
        CountDownLatch release = new CountDownLatch(1);
        HttpServer server = broker(exchange -> {
            try {
                release.await();
            } catch (InterruptedException ignored) {
                // released at the end of the test
            }
            answerDone(exchange);   // once released the broker is healthy, so close() can drain every job
        });
        GpuBrokerClient client = new GpuBrokerClient(
                new GpuBrokerHttp("http://127.0.0.1:" + server.getAddress().getPort(), "t", Duration.ofSeconds(60)),
                "t", 50, Duration.ofMillis(50));
        try {
            client.submit("q", new byte[0], "text/plain", Priority.FOREGROUND);   // job-1: its query will hang the poller
            Thread.sleep(300);                                               // let the poll round start the stuck query
            assertTimeoutPreemptively(Duration.ofSeconds(5), () -> {
                for (int i = 0; i < 10; i++) {
                    client.submit("q", new byte[0], "text/plain", Priority.FOREGROUND);
                }
            }, "requestSlot/recordSubmitted must keep progressing while the poller actor is stuck in a query");
        } finally {
            release.countDown();
            client.close();
            server.stop(0);
        }
    }

    @Test
    void aQueryThatTimesOutIsAskedAgainNextRound_andThenCompletesTheJob() throws Exception {
        AtomicInteger gets = new AtomicInteger();
        HttpServer server = broker(exchange -> {
            if (gets.incrementAndGet() == 1) {
                try {
                    Thread.sleep(2_000);   // far past the 200 ms timeout
                } catch (InterruptedException ignored) {
                    // the server is stopped at the end
                }
                exchange.close();
            } else {
                answerDone(exchange);
            }
        });
        GpuBrokerClient client = new GpuBrokerClient(
                new GpuBrokerHttp("http://127.0.0.1:" + server.getAddress().getPort(), "t", Duration.ofMillis(200)),
                "t", 5, Duration.ofMillis(50));
        List<JobResult> seen = new CopyOnWriteArrayList<>();
        CountDownLatch completed = new CountDownLatch(1);
        try {
            client.submit("q", new byte[0], "text/plain", Priority.FOREGROUND, r -> {
                seen.add(r);
                completed.countDown();
            });
            assertTrue(completed.await(10, TimeUnit.SECONDS), "the retry after the timed-out round must complete the job");
            assertEquals(JobResult.Status.DONE, seen.get(0).status());
            assertTrue(gets.get() >= 2, "asked at least twice: " + gets.get());
        } finally {
            client.close();
            server.stop(0);
        }
    }
}
