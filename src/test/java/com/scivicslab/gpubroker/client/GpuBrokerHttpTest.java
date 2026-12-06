package com.scivicslab.gpubroker.client;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/** Pure parsing tests for {@link GpuBrokerHttp#parseTotalSlots}: no HTTP call is made. */
@DisplayName("GpuBrokerHttp — reading totalSlots out of GET /queues")
class GpuBrokerHttpTest {

    private static final String QUEUES = "["
            + "{\"name\":\"chat-qwen3.8-flash-next\",\"activeSlots\":0,\"idleSlots\":32,\"totalSlots\":32},"
            + "{\"name\":\"whisper-transcript\",\"activeSlots\":1,\"idleSlots\":1,\"totalSlots\":2,"
            + "\"endpoints\":[{\"address\":\"192.168.5.13:8003\"},{\"address\":\"192.168.5.18:8003\"}]}"
            + "]";

    private final GpuBrokerHttp http = new GpuBrokerHttp("http://127.0.0.1:1", "test-submitter");

    @org.junit.jupiter.api.AfterEach
    void closeHttp() {
        http.close();
    }

    @Test
    void parseTotalSlots_knownQueue_returnsItsTotalSlots() {
        assertEquals(2, http.parseTotalSlots(QUEUES, "whisper-transcript"));
        assertEquals(32, http.parseTotalSlots(QUEUES, "chat-qwen3.8-flash-next"));
    }

    @Test
    void parseTotalSlots_unknownQueue_returnsZero() {
        assertEquals(0, http.parseTotalSlots(QUEUES, "marker-ocr"));
        assertEquals(0, http.parseTotalSlots("[]", "whisper-transcript"));
    }

    @Test
    void parseTotalSlots_malformedBody_throwsClientException() {
        assertThrows(GpuBrokerClientException.class, () -> http.parseTotalSlots("not json", "whisper-transcript"));
    }

    @Test
    void getJobResult_404_isUnknown_notPending() throws Exception {
        com.sun.net.httpserver.HttpServer server =
                com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            exchange.sendResponseHeaders(404, -1);
            exchange.close();
        });
        server.start();
        GpuBrokerHttp real = new GpuBrokerHttp("http://127.0.0.1:" + server.getAddress().getPort(), "test");
        try {

            assertEquals(JobResult.Status.UNKNOWN, real.getJobResult("marker-ocr", "gone").status());
        } finally {
            real.close();
            server.stop(0);
        }
    }

    @Test
    void getJobResult_aBrokerThatNeverAnswers_failsAfterTheTimeout_insteadOfHangingTheCaller() throws Exception {
        com.sun.net.httpserver.HttpServer server =
                com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        Hold release = new Hold();
        server.createContext("/", exchange -> {
            release.await();
            exchange.close();
        });
        server.start();
        GpuBrokerHttp real = new GpuBrokerHttp("http://127.0.0.1:" + server.getAddress().getPort(), "test",
                    java.time.Duration.ofMillis(300));
        try {
            long start = System.nanoTime();
            GpuBrokerClientException e = assertThrows(GpuBrokerClientException.class, () -> real.getJobResult("q", "stuck"));
            long elapsedMillis = (System.nanoTime() - start) / 1_000_000;
            org.junit.jupiter.api.Assertions.assertTrue(elapsedMillis < 5_000, "gave up after the timeout, took " + elapsedMillis);
            org.junit.jupiter.api.Assertions.assertTrue(e.getMessage().contains("timed out"), e.getMessage());
        } finally {
            release.open();
            real.close();
            server.stop(0);
        }
    }

    @Test
    void getJobResult_aBrokerThatStallsInTheBody_failsAfterTheTimeoutToo() throws Exception {
        com.sun.net.httpserver.HttpServer server =
                com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        Hold release = new Hold();
        server.createContext("/", exchange -> {
            exchange.sendResponseHeaders(200, 1000);   // promises 1000 bytes ...
            exchange.getResponseBody().write("{".getBytes());
            exchange.getResponseBody().flush();
            release.await();                        // ... and never delivers them
            exchange.close();
        });
        server.start();
        GpuBrokerHttp real = new GpuBrokerHttp("http://127.0.0.1:" + server.getAddress().getPort(), "test",
                    java.time.Duration.ofMillis(300));
        try {
            long start = System.nanoTime();
            GpuBrokerClientException e = assertThrows(GpuBrokerClientException.class, () -> real.getJobResult("q", "stuck"));
            long elapsedMillis = (System.nanoTime() - start) / 1_000_000;
            org.junit.jupiter.api.Assertions.assertTrue(elapsedMillis < 5_000, "gave up after the timeout, took " + elapsedMillis);
            org.junit.jupiter.api.Assertions.assertTrue(e.getMessage().contains("timed out"), e.getMessage());
        } finally {
            release.open();
            real.close();
            server.stop(0);
        }
    }
}
