/*
 * Kibana Workflows connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.workflow;

import com.sun.net.httpserver.HttpServer;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** The calls made to Kibana, against a local HTTP server standing in for it. */
class KibanaClientTests {

    record Reply(int status, String body) {}

    private HttpServer server;
    /** Every request received, as "METHOD raw-path?raw-query". */
    private final List<String> requests = new CopyOnWriteArrayList<>();
    private final AtomicInteger invalidated = new AtomicInteger();
    /** What the server answers a request ("METHOD raw-path?raw-query") with. */
    private volatile Function<String, Reply> kibana = request -> new Reply(404, "{\"message\":\"Not Found\"}");

    record Redirect(int status, String location) {}

    /** When set, what the server answers every request with instead. */
    private volatile Redirect redirect;

    @BeforeEach
    void startServer() throws IOException {
        server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        server.createContext("/", exchange -> {
            URI uri = exchange.getRequestURI();
            String request = exchange.getRequestMethod() + " " + uri.getRawPath() + (uri.getRawQuery() == null ? "" : "?" + uri.getRawQuery());
            requests.add(request);
            exchange.getRequestBody().readAllBytes();
            Redirect to = redirect;
            if (to != null) {
                exchange.getResponseHeaders().add("Location", to.location());
                exchange.sendResponseHeaders(to.status(), -1);
                exchange.close();
                return;
            }
            Reply reply = kibana.apply(request);
            byte[] body = reply.body().getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(reply.status(), body.length == 0 ? -1 : body.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(body);
            }
        });
        server.start();
    }

    @AfterEach
    void stopServer() {
        server.stop(0);
    }

    private String url() {
        return "http://127.0.0.1:" + server.getAddress().getPort();
    }

    private KibanaClient client(WorkflowConfig config) {
        return new KibanaClient(config, () -> new KibanaClient.Key("ApiKey test", invalidated::incrementAndGet));
    }

    private KibanaClient client(String kibanaUrl) {
        return client(WorkflowConfig.parse("workflow://wf", Map.of("kibana_url", kibanaUrl, "timeout", 5)));
    }

    /** A Kibana under {@code base} with one workflow, id {@code wf}, whose run {@code e1} has completed. */
    private static Function<String, Reply> oneWorkflow(String base) {
        return request -> {
            if (request.equals("GET " + base + "/api/workflows/workflow/wf")) {
                return new Reply(200, "{\"id\":\"wf\",\"name\":\"wf\"}");
            }
            if (request.equals("POST " + base + "/api/workflows/workflow/wf/run")) {
                return new Reply(200, "{\"workflowExecutionId\":\"e1\"}");
            }
            if (request.equals("GET " + base + "/api/workflows/executions/e1?includeOutput=true")) {
                return new Reply(200, "{\"status\":\"completed\",\"stepExecutions\":[{\"stepId\":\"out\",\"output\":[1,2]}]}");
            }
            return new Reply(404, "{\"message\":\"Not Found\"}");
        };
    }

    @Test
    void runsAWorkflowUnderABasePathWithOrWithoutATrailingSlash() {
        kibana = oneWorkflow("/kibana");
        for (String base : List.of("/kibana", "/kibana/")) {
            requests.clear();
            try (KibanaClient client = client(url() + base)) {
                Map<String, Object> run = client.await(client.run(client.workflowId()));
                assertEquals(List.of(1L, 2L), WorkflowOutput.stepOutput(run, null));
            }
            assertEquals("POST /kibana/api/workflows/workflow/wf/run", requests.get(requests.size() - 2));
            assertEquals("GET /kibana/api/workflows/executions/e1?includeOutput=true", requests.get(requests.size() - 1));
        }
        assertEquals(2, invalidated.get());
    }

    @Test
    void theSpaceAndTheWorkflowAreEncodedIntoThePath() {
        WorkflowConfig config = WorkflowConfig.parse("workflow://a%2Fb%3Fc%23d", Map.of("kibana_url", url(), "space", "my space/..",
            "timeout", 5));
        kibana = request -> request.contains("?") ? new Reply(200, "{\"results\":[]}") : new Reply(404, "{\"message\":\"Not Found\"}");
        try (KibanaClient client = client(config)) {
            assertThrows(IllegalArgumentException.class, client::workflowId);
        }
        assertEquals("GET /s/my%20space%2F../api/workflows/workflow/a%2Fb%3Fc%23d", requests.get(0));
        assertEquals("GET /s/my%20space%2F../api/workflows?size=100&page=1", requests.get(1));
    }

    @Test
    void aQueryInTheBaseUrlNeverBecomesTheRequest() {
        // parse refuses such a URL; even if one got here, only its scheme, host, port and path are used
        WorkflowConfig config = new WorkflowConfig("workflow://wf", "wf", URI.create(url() + "/_search?x="), "default", Map.of(), null,
            null, true, null, Duration.ofSeconds(5), null);
        try (KibanaClient client = client(config)) {
            assertThrows(RuntimeException.class, client::workflowId);
        }
        assertEquals("GET /_search/api/workflows/workflow/wf", requests.get(0));
    }

    private String failure(Runnable call) {
        return assertThrows(IllegalStateException.class, call::run).getMessage();
    }

    @Test
    void kibanasOwnErrorMessageReachesTheUser() {
        kibana = request -> new Reply(403, "{\"statusCode\":403,\"error\":\"Forbidden\",\"message\":\"API [POST /api/workflows] is "
            + "unauthorized for user, this action is granted by the Kibana privileges [workflowsManagement:execute]\"}");
        try (KibanaClient client = client(url())) {
            KibanaClient.Refused refused = assertThrows(KibanaClient.Refused.class, client::workflowId);
            assertEquals(403, refused.status);
            assertTrue(refused.getMessage().contains("HTTP 403"), refused.getMessage());
            assertTrue(refused.getMessage().contains("unauthorized for user, this action is granted by the Kibana privileges "
                + "[workflowsManagement:execute]"), refused.getMessage());
        }
        kibana = request -> new Reply(502, "{\"error\":\"Bad Gateway\"}");
        try (KibanaClient client = client(url())) {
            assertTrue(failure(client::workflowId).contains("HTTP 502: Bad Gateway"));
        }
    }

    @Test
    void anErrorBodyThatIsNotKibanasIsNotEchoed() {
        for (String body : List.of(
            "<html>internal admin page: SECRET</html>",
            "{\"error\":{\"root_cause\":[{\"reason\":\"SECRET\"}]},\"status\":400}",
            "{\"message\":{\"nested\":\"SECRET\"}}",
            "[\"SECRET\"]",
            "\"SECRET\""
        )) {
            kibana = request -> new Reply(500, body);
            try (KibanaClient client = client(url())) {
                String message = failure(client::workflowId);
                assertTrue(message.contains("HTTP 500"), message);
                assertFalse(message.contains("SECRET"), message);
            }
        }
    }

    @Test
    void anUnexpectedOkBodyIsNotEchoed() {
        // 200, but not a JSON object
        kibana = request -> request.startsWith("GET /api/workflows/workflow/") ? new Reply(404, "") : new Reply(200, "[\"SECRET\"]");
        try (KibanaClient client = client(url())) {
            String message = failure(client::workflowId);
            assertTrue(message.contains("unexpected response"), message);
            assertFalse(message.contains("SECRET"), message);
        }
        // 200 and an object, but no execution id: its field names say what came back, its values stay out
        kibana = request -> new Reply(200, "{\"hits\":{\"hits\":[{\"_source\":\"SECRET\"}]},\"took\":1}");
        try (KibanaClient client = client(url())) {
            String message = failure(() -> client.run("wf"));
            assertTrue(message.contains("Kibana didn't return an execution id"), message);
            assertTrue(message.contains("hits") && message.contains("took"), message);
            assertFalse(message.contains("SECRET"), message);
        }
    }

    @Test
    void aResponseOverTheSizeLimitIsRefusedNotReadWhole() {
        int limit = KibanaClient.maxResponseBytes;
        KibanaClient.maxResponseBytes = 1024;
        try {
            String atTheLimit = "{\"id\":\"wf\",\"pad\":\"" + "x".repeat(1024 - 20) + "\"}";
            assertEquals(1024, atTheLimit.length());
            kibana = request -> new Reply(200, atTheLimit);
            try (KibanaClient client = client(url())) {
                assertEquals("wf", client.workflowId());
            }
            // an error body counts too, and a chunked one with no Content-Length
            for (int status : new int[] { 200, 500 }) {
                kibana = request -> new Reply(status, "[" + "1,".repeat(100_000) + "1]");
                try (KibanaClient client = client(url() + "/" + status)) {
                    String message = failure(client::workflowId);
                    assertTrue(message.contains("larger than 1024 bytes"), message);
                }
            }
        } finally {
            KibanaClient.maxResponseBytes = limit;
        }
    }

    @Test
    void aRedirectIsNeverFollowed() throws IOException {
        // a second server stands in for wherever a redirect points: the user's key must never reach it
        List<String> elsewhere = new CopyOnWriteArrayList<>();
        HttpServer other = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        other.createContext("/", exchange -> {
            elsewhere.add(exchange.getRequestMethod() + " " + exchange.getRequestURI() + " " + exchange.getRequestHeaders().getFirst(
                "Authorization"));
            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        });
        other.start();
        try {
            String target = "http://127.0.0.1:" + other.getAddress().getPort() + "/api/workflows/workflow/wf";
            for (int status : new int[] { 301, 302, 303, 307, 308 }) {
                redirect = new Redirect(status, target);
                requests.clear();
                try (KibanaClient client = client(url())) {
                    KibanaClient.Refused refused = assertThrows(KibanaClient.Refused.class, client::workflowId);
                    assertEquals(status, refused.status);
                }
                assertEquals(List.of("GET /api/workflows/workflow/wf"), requests);
            }
            assertEquals(List.of(), elsewhere);
        } finally {
            redirect = null;
            other.stop(0);
        }
    }

    /** A Kibana whose run {@code e1} of {@code wf} never ends, and that takes a cancel call for it. */
    private static Function<String, Reply> neverEnding() {
        return request -> {
            if (request.equals("GET /api/workflows/workflow/wf")) {
                return new Reply(200, "{\"id\":\"wf\",\"name\":\"wf\"}");
            }
            if (request.equals("POST /api/workflows/workflow/wf/run")) {
                return new Reply(200, "{\"workflowExecutionId\":\"e1\"}");
            }
            if (request.equals("GET /api/workflows/executions/e1?includeOutput=true")) {
                return new Reply(200, "{\"status\":\"running\"}");
            }
            if (request.equals("POST /api/workflows/executions/e1/cancel")) {
                return new Reply(200, "");
            }
            return new Reply(404, "{\"message\":\"Not Found\"}");
        };
    }

    @Test
    void aCancelledQueryStopsWaitingCancelsTheRunAndGivesUpItsKey() {
        kibana = neverEnding();
        AtomicBoolean cancelled = new AtomicBoolean();
        // what the run's key was still good for when Kibana was asked to cancel: the call is made with it
        AtomicInteger invalidatedBeforeCancel = new AtomicInteger(-1);
        Function<String, Reply> inner = kibana;
        kibana = request -> {
            if (request.endsWith("/cancel")) {
                invalidatedBeforeCancel.set(invalidated.get());
            }
            return inner.apply(request);
        };
        // a timeout of 60s: only the cancellation can end this wait in time
        WorkflowConfig config = WorkflowConfig.parse("workflow://wf", Map.of("kibana_url", url(), "timeout", 60));
        KibanaClient client = new KibanaClient(config, () -> new KibanaClient.Key("ApiKey test", invalidated::incrementAndGet),
            cancelled::get);
        long start = System.nanoTime();
        try (client) {
            String run = client.run(client.workflowId());
            new Thread(() -> {
                try {
                    Thread.sleep(700);
                } catch (InterruptedException e) {
                    // cancel at once
                }
                cancelled.set(true);
            }).start();
            KibanaClient.Cancelled e = assertThrows(KibanaClient.Cancelled.class, () -> client.await(run));
            assertTrue(e.getMessage().contains("query cancelled while workflow [wf] run e1 was running"), e.getMessage());
        }
        long millis = (System.nanoTime() - start) / 1_000_000;
        assertTrue(millis < 5_000, "took " + millis + " ms");
        assertEquals("POST /api/workflows/executions/e1/cancel", requests.get(requests.size() - 1));
        assertEquals(1, requests.stream().filter(r -> r.endsWith("/cancel")).count());
        assertEquals(0, invalidatedBeforeCancel.get(), "the run is cancelled with the key, so before the key is invalidated");
        assertEquals(1, invalidated.get());
    }

    @Test
    void aCancelledQueryDoesNotWaitForAKibanaThatDoesNotAnswer() throws InterruptedException {
        CountDownLatch release = new CountDownLatch(1);
        kibana = request -> {
            try {
                release.await(30, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            return new Reply(200, "{\"id\":\"wf\"}");
        };
        AtomicBoolean cancelled = new AtomicBoolean();
        long start = System.nanoTime();
        try (KibanaClient client = new KibanaClient(WorkflowConfig.parse("workflow://wf", Map.of("kibana_url", url(), "timeout", 60)),
            () -> new KibanaClient.Key("ApiKey test", invalidated::incrementAndGet), cancelled::get)) {
            new Thread(() -> {
                while (requests.isEmpty()) {
                    Thread.onSpinWait();
                }
                cancelled.set(true);
            }).start();
            assertThrows(KibanaClient.Cancelled.class, client::workflowId);
        } finally {
            release.countDown();
        }
        long millis = (System.nanoTime() - start) / 1_000_000;
        assertTrue(millis < 5_000, "took " + millis + " ms");
        // no run was started, so there is none to cancel
        assertEquals(List.of("GET /api/workflows/workflow/wf"), requests);
        assertEquals(1, invalidated.get());
    }

    @Test
    void anInterruptedWaitEndsAsCancelledAndStillCancelsTheRun() {
        kibana = neverEnding();
        WorkflowConfig config = WorkflowConfig.parse("workflow://wf", Map.of("kibana_url", url(), "timeout", 60));
        Thread waiting = Thread.currentThread();
        try (KibanaClient client = client(config)) {
            String run = client.run(client.workflowId());
            new Thread(() -> {
                try {
                    Thread.sleep(500);
                } catch (InterruptedException e) {
                    // interrupt at once
                }
                waiting.interrupt();
            }).start();
            assertThrows(KibanaClient.Cancelled.class, () -> client.await(run));
            assertTrue(Thread.currentThread().isInterrupted(), "the interrupt is kept for the caller");
        } finally {
            Thread.interrupted();
        }
        assertEquals("POST /api/workflows/executions/e1/cancel", requests.get(requests.size() - 1));
        assertEquals(1, invalidated.get());
    }

    @Test
    void aQueryAlreadyCancelledMakesNoKeyAndCallsNothing() {
        AtomicInteger keys = new AtomicInteger();
        WorkflowConfig config = WorkflowConfig.parse("workflow://wf", Map.of("kibana_url", url(), "timeout", 5));
        assertThrows(KibanaClient.Cancelled.class, () -> new KibanaClient(config, () -> {
            keys.incrementAndGet();
            return new KibanaClient.Key("ApiKey test", invalidated::incrementAndGet);
        }, () -> true));
        assertEquals(0, keys.get());
        assertEquals(List.of(), requests);
    }

    @Test
    void aKeyThatCannotBeMadeLeavesNoHttpClientBehind() throws InterruptedException {
        long before = httpClientThreads();
        WorkflowConfig config = WorkflowConfig.parse("workflow://wf", Map.of("kibana_url", url(), "timeout", 5));
        for (int i = 0; i < 5; i++) {
            assertThrows(IllegalStateException.class, () -> new KibanaClient(config, () -> {
                throw new IllegalStateException("couldn't create an API key");
            }));
        }
        for (int i = 0; i < 50 && httpClientThreads() > before; i++) {
            Thread.sleep(100);
        }
        assertTrue(httpClientThreads() <= before, "threads left: " + httpClientThreads() + ", before: " + before);
    }

    @Test
    void forAQueryTheUrlIsCheckedBeforeAKeyIsMade() {
        // no node here, so making a key would fail with "isn't initialised": the URL's refusal must come first
        WorkflowConfig http = WorkflowConfig.parse("workflow://wf", Map.of("kibana_url", url()));
        String message = assertThrows(IllegalArgumentException.class, () -> KibanaClient.forQuery(http, () -> false)).getMessage();
        assertTrue(message.contains(KibanaUrlPolicy.ALLOW_INSECURE_HTTP_SETTING), message);

        WorkflowNode.allowedKibanaHosts(List.of("kb.example.com"));
        try {
            WorkflowConfig elsewhere = WorkflowConfig.parse("workflow://wf", Map.of("kibana_url", "https://attacker.example.com"));
            message = assertThrows(IllegalArgumentException.class, () -> KibanaClient.forQuery(elsewhere, () -> false)).getMessage();
            assertTrue(message.contains(KibanaUrlPolicy.ALLOWED_HOSTS_SETTING), message);
        } finally {
            WorkflowNode.allowedKibanaHosts(List.of());
        }
        assertEquals(List.of(), requests);
    }

    private static long httpClientThreads() {
        return Thread.getAllStackTraces().keySet().stream().filter(t -> t.getName().startsWith("HttpClient-") && t.isAlive()).count();
    }

    @Test
    void closingEndsTheHttpClientsThreads() throws InterruptedException {
        kibana = oneWorkflow("");
        long before = httpClientThreads();
        KibanaClient client = client(url());
        client.await(client.run(client.workflowId()));
        assertTrue(httpClientThreads() > before, "the client has a selector thread while it is open");
        client.close();
        for (int i = 0; i < 50 && httpClientThreads() > before; i++) {
            Thread.sleep(100);
        }
        assertTrue(httpClientThreads() <= before, "threads left: " + httpClientThreads() + ", before: " + before);
        assertEquals(1, invalidated.get());
        // kept reachable to here: an unreachable client's threads end by themselves, but only some time after a GC
        java.lang.ref.Reference.reachabilityFence(client);
    }

    /** A listing page: {@code filler} workflows with other names, then one per id in {@code ids}, all named {@code wf}. */
    private static Reply listing(int filler, String... ids) {
        StringBuilder b = new StringBuilder("{\"results\":[");
        for (int i = 0; i < filler; i++) {
            b.append("{\"id\":\"other-").append(i).append("\",\"name\":\"other\"},");
        }
        for (String id : ids) {
            b.append("{\"id\":\"").append(id).append("\",\"name\":\"wf\"},");
        }
        if (b.charAt(b.length() - 1) == ',') {
            b.setLength(b.length() - 1);
        }
        return new Reply(200, b.append("]}").toString());
    }

    /** A Kibana where {@code wf} is a name, not an id, and the listing's pages are {@code pages}. */
    private static Function<String, Reply> named(Reply... pages) {
        return request -> {
            for (int i = 0; i < pages.length; i++) {
                if (request.equals("GET /api/workflows?size=100&page=" + (i + 1))) {
                    return pages[i];
                }
            }
            return request.startsWith("GET /api/workflows?") ? listing(0) : new Reply(404, "{\"message\":\"Not Found\"}");
        };
    }

    @Test
    void aNameIsResolvedToItsId() {
        kibana = named(listing(100), listing(3, "id-1"));
        try (KibanaClient client = client(url())) {
            assertEquals("id-1", client.workflowId());
        }
    }

    @Test
    void aNameSeveralWorkflowsHaveIsAnErrorNotTheLastOne() {
        kibana = named(listing(2, "id-1", "id-2"));
        try (KibanaClient client = client(url())) {
            String message = assertThrows(IllegalArgumentException.class, client::workflowId).getMessage();
            assertTrue(message.contains("2 workflows are named [wf]"), message);
            assertTrue(message.contains("workflow://<id>"), message);
        }
        // the second one may be on a later page than the first
        kibana = request -> named(listing(99, "id-1"), listing(100), listing(1, "id-2")).apply(request.replace("/pages", ""));
        try (KibanaClient client = client(url() + "/pages")) {
            String message = assertThrows(IllegalArgumentException.class, client::workflowId).getMessage();
            assertTrue(message.contains("2 workflows are named [wf]"), message);
        }
    }

    @Test
    void aNamesIdIsRememberedOnlyBriefly() {
        java.util.concurrent.atomic.AtomicLong now = new java.util.concurrent.atomic.AtomicLong(1_000_000);
        KibanaClient.clock = now::get;
        try {
            kibana = named(listing(0, "id-1"));
            try (KibanaClient client = client(url())) {
                assertEquals("id-1", client.workflowId());
            }
            // someone makes a second workflow with the name: within the minute the remembered id still answers...
            kibana = named(listing(0, "id-1", "id-2"));
            requests.clear();
            now.addAndGet(KibanaClient.ID_MILLIS);
            try (KibanaClient client = client(url())) {
                assertEquals("id-1", client.workflowId());
            }
            assertEquals(List.of(), requests);
            // ...and after it the name is looked up again, and is ambiguous
            now.addAndGet(1);
            try (KibanaClient client = client(url())) {
                assertThrows(IllegalArgumentException.class, client::workflowId);
            }
        } finally {
            KibanaClient.clock = System::currentTimeMillis;
        }
    }

    @Test
    void aRememberedIdKibanaNoLongerHasIsForgotten() {
        kibana = named(listing(0, "id-1"));
        try (KibanaClient client = client(url())) {
            assertEquals("id-1", client.workflowId());
            // the workflow is deleted and made again under the same name: the run of the remembered id is a 404...
            kibana = named(listing(0, "id-2"));
            assertEquals(404, assertThrows(KibanaClient.Refused.class, () -> client.run(client.workflowId())).status);
        }
        // ...and the next query looks the name up again
        try (KibanaClient client = client(url())) {
            assertEquals("id-2", client.workflowId());
        }
    }
}
