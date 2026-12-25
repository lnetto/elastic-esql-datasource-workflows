/*
 * Kibana Workflows connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.workflow;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.Socket;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.GeneralSecurityException;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLEngine;
import javax.net.ssl.TrustManager;
import javax.net.ssl.TrustManagerFactory;
import javax.net.ssl.X509ExtendedTrustManager;

/**
 * The Kibana Workflows API calls the connector makes (JDK HttpClient, TLS per dataset):
 * <ul>
 *   <li>{@code GET  /api/workflows/workflow/{id}} and {@code GET /api/workflows}: name → id</li>
 *   <li>{@code POST /api/workflows/workflow/{id}/run}: start a run with the dataset's inputs</li>
 *   <li>{@code GET  /api/workflows/executions/{id}?includeOutput=true}: status, then every step's output</li>
 * </ul>
 */
final class KibanaClient implements AutoCloseable {

    static final Set<String> RUNNING = Set.of("pending", "running", "waiting", "waiting_for_input", "queued");

    /**
     * The most of a response that is read. A run's output is held in memory whole, and more than once while it is
     * turned into rows, so there has to be a most. Not final: tests lower it.
     */
    static int maxResponseBytes = 100 * 1024 * 1024;

    /**
     * How long a workflow's id is remembered. Names aren't unique in Kibana and workflows come and go, so not for
     * long: a second workflow given a name already in use is noticed within this.
     */
    static final long ID_MILLIS = 60_000;

    record RememberedId(String id, long at) {}

    /** Workflow name → id, per Kibana + space, for {@link #ID_MILLIS}. */
    private static final Map<String, RememberedId> IDS = new ConcurrentHashMap<>();

    static LongSupplier clock = System::currentTimeMillis;

    /** What Kibana is called with, and how to give it up when the run is over. */
    record Key(String authorization, Runnable invalidate) {}

    private final WorkflowConfig config;
    private final HttpClient http;
    private final String authorization;
    private final Key userKey;

    KibanaClient(WorkflowConfig config) {
        this(config, () -> {
            UserKey key = UserKey.create(config.timeout());
            return new Key(key.authorization(), key::close);
        });
    }

    KibanaClient(WorkflowConfig config, Supplier<Key> key) {
        this.config = config;
        HttpClient.Builder b = HttpClient.newBuilder().connectTimeout(java.time.Duration.ofSeconds(30)).followRedirects(HttpClient.Redirect.NEVER);
        if (config.kibanaUrl().getScheme().equals("https")) {
            b.sslContext(sslContext(config));
        }
        this.http = b.build();
        // Kibana is always called as the user running the query, with a key made for this call
        this.userKey = key.get();
        this.authorization = userKey.authorization();
    }

    /**
     * The URL of a Workflows API call: Kibana's scheme, host, port and base path, then the space, the API and
     * {@code path} (its segments already encoded). Nothing else of the base URL is used, so nothing in it can turn
     * the call into another request.
     */
    static URI apiUri(WorkflowConfig config, String path, String query) {
        URI kibana = config.kibanaUrl();
        String base = kibana.getRawPath() == null ? "" : kibana.getRawPath().replaceFirst("/+$", "");
        return URI.create(kibana.getScheme() + "://" + kibana.getHost() + (kibana.getPort() < 0 ? "" : ":" + kibana.getPort()) + base
            + (config.space().equals("default") ? "" : "/s/" + enc(config.space())) + "/api/workflows" + path
            + (query == null ? "" : "?" + query));
    }

    /** Invalidates the querying user's key, and ends the HTTP client: its connections and its selector thread. */
    @Override
    public void close() {
        try {
            userKey.invalidate().run();
        } finally {
            // otherwise they stay until a GC finds the client, one set per run
            http.shutdownNow();
        }
    }

    private String idKey() {
        return config.kibanaUrl() + "|" + config.space() + "|" + config.workflow();
    }

    /**
     * The workflow's id: the resource is tried as an id first, then matched against workflow names. A name that
     * several workflows have is an error: which of them runs must not depend on who made one last.
     */
    String workflowId() {
        String key = idKey();
        long now = clock.getAsLong();
        IDS.values().removeIf(r -> now - r.at() > ID_MILLIS);
        RememberedId remembered = IDS.get(key);
        if (remembered != null) {
            return remembered.id();
        }
        Response byId = get("/workflow/" + enc(config.workflow()), null);
        String id = null;
        if (byId.statusCode() == 200) {
            id = config.workflow();
        } else if (byId.statusCode() == 404) {
            Set<String> named = new LinkedHashSet<>();    // a set: a workflow may show on two pages if the listing moves
            for (int page = 1; page <= 50; page++) {
                Map<String, Object> list = json(get("", "size=100&page=" + page), "list workflows");
                List<?> results = list.get("results") instanceof List<?> l ? l : List.of();
                for (Object o : results) {
                    if (o instanceof Map<?, ?> w && config.workflow().equals(w.get("name"))) {
                        named.add(String.valueOf(w.get("id")));
                    }
                }
                if (results.size() < 100) {
                    break;
                }
            }
            if (named.isEmpty()) {
                throw new IllegalArgumentException("no workflow named or with id [" + config.workflow() + "] in Kibana space ["
                    + config.space() + "]");
            }
            if (named.size() > 1) {
                throw new IllegalArgumentException(named.size() + " workflows are named [" + config.workflow() + "] in Kibana space ["
                    + config.space() + "] (ids " + abbreviate(String.join(", ", named)) + "); give the dataset the id of the one to "
                    + "run: workflow://<id>");
            }
            id = named.iterator().next();
        } else {
            throw error("get workflow", byId);
        }
        IDS.put(key, new RememberedId(id, now));
        return id;
    }

    /** Starts a run; returns the execution id. */
    String run(String workflowId) {
        String body = Json.write(Map.of("inputs", config.inputs()));
        Response resp = send(request("/workflow/" + enc(workflowId) + "/run", null)
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(body))
            .build());
        if (resp.statusCode() == 404) {
            // a remembered id of a workflow that has since been deleted: look the name up again next time
            IDS.remove(idKey());
        }
        Map<String, Object> m = json(resp, "run workflow");
        Object id = m.get("workflowExecutionId");
        if (id == null) {
            // the names of what came back, never the values: they may not be Kibana's to show
            throw new IllegalStateException("Kibana didn't return an execution id (it returned " + abbreviate(m.keySet().toString())
                + ")");
        }
        return id.toString();
    }

    /** Polls until the run ends; returns it with every step's output. Throws if it didn't complete. */
    Map<String, Object> await(String executionId) {
        long deadline = System.nanoTime() + config.timeout().toNanos();
        long sleep = 100;
        while (true) {
            Map<String, Object> exec = json(get("/executions/" + enc(executionId), "includeOutput=true"), "get execution");
            String status = String.valueOf(exec.get("status"));
            if (RUNNING.contains(status) == false) {
                if (status.equals("completed") == false) {
                    throw new IllegalStateException("workflow [" + config.workflow() + "] run " + executionId + " ended " + status
                        + describeError(exec));
                }
                return exec;
            }
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("workflow [" + config.workflow() + "] run " + executionId + " still " + status + " after "
                    + config.timeout().toSeconds() + "s (raise [timeout])");
            }
            try {
                Thread.sleep(sleep);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("interrupted waiting for workflow [" + config.workflow() + "]", e);
            }
            sleep = Math.min(sleep * 2, 500);
        }
    }

    private static String describeError(Map<String, Object> exec) {
        StringBuilder b = new StringBuilder();
        if (exec.get("error") != null) {
            b.append(": ").append(errorText(exec.get("error")));
        }
        if (exec.get("stepExecutions") instanceof List<?> steps) {
            for (Object o : steps) {
                if (o instanceof Map<?, ?> s && s.get("error") != null) {
                    b.append(" [step ").append(s.get("stepId")).append(": ").append(errorText(s.get("error"))).append("]");
                }
            }
        }
        return b.toString();
    }

    private static String errorText(Object e) {
        if (e instanceof Map<?, ?> m && m.get("message") != null) {
            return String.valueOf(m.get("message"));
        }
        return String.valueOf(e);
    }

    /** A response's status and its body, read up to {@link #maxResponseBytes}. */
    record Response(int statusCode, String body) {}

    private Response get(String path, String query) {
        return send(request(path, query).GET().build());
    }

    private HttpRequest.Builder request(String path, String query) {
        return HttpRequest.newBuilder(apiUri(config, path, query))
            .timeout(java.time.Duration.ofSeconds(60))
            .header("Authorization", authorization)
            .header("kbn-xsrf", "esql-datasource-workflow");
    }

    private Response send(HttpRequest req) {
        try {
            HttpResponse<InputStream> resp = http.send(req, HttpResponse.BodyHandlers.ofInputStream());
            // closing the stream before its end drops the rest of the body, unread
            try (InputStream in = resp.body()) {
                byte[] body = in.readNBytes(maxResponseBytes + 1);
                if (body.length > maxResponseBytes) {
                    throw new IllegalStateException("Kibana's response is larger than " + maxResponseBytes + " bytes, the most that "
                        + "is read: have the workflow return less");
                }
                return new Response(resp.statusCode(), new String(body, StandardCharsets.UTF_8));
            }
        } catch (IOException e) {
            String hint = "";
            for (Throwable t = e; t != null; t = t.getCause()) {
                if (t instanceof java.nio.channels.UnresolvedAddressException || t instanceof java.net.UnknownHostException) {
                    hint = " (host not found)";
                } else if (t instanceof javax.net.ssl.SSLHandshakeException) {
                    hint = " (TLS: Kibana's certificate isn't trusted; set [ca_cert], or [verify_tls] false)";
                }
            }
            throw new IllegalStateException("Kibana " + config.kibanaUrl() + " unreachable" + hint + ": " + e, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted calling Kibana " + config.kibanaUrl(), e);
        }
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> json(Response resp, String what) {
        if (resp.statusCode() != 200) {
            throw error(what, resp);
        }
        Object parsed = Json.parse(resp.body());
        if (parsed instanceof Map<?, ?> m) {
            return (Map<String, Object>) m;
        }
        throw new IllegalStateException("Kibana " + what + ": unexpected response (not a JSON object)");
    }

    /** Kibana answered an error: its HTTP status, and the message with Kibana's own reason when it gave one. */
    static final class Refused extends IllegalStateException {
        final int status;

        Refused(int status, String message) {
            super(message);
            this.status = status;
        }
    }

    private Refused error(String what, Response resp) {
        String hint = switch (resp.statusCode()) {
            case 401 -> " (the querying user's key was refused)";
            case 403 -> " (the key/user lacks the Workflows privileges in this space)";
            case 404 -> " (Workflows not available at this Kibana URL/space?)";
            default -> "";
        };
        // Only an error shaped like Kibana's ({"message": "..."} or {"error": "..."}) is passed on. Anything else
        // may be another service's page, which the querying user has no business reading: the status is enough.
        String reason = null;
        try {
            if (Json.parse(resp.body()) instanceof Map<?, ?> m) {
                reason = m.get("message") instanceof String s ? s : m.get("error") instanceof String s ? s : null;
            }
        } catch (IllegalArgumentException e) {
            // not JSON
        }
        return new Refused(resp.statusCode(), "Kibana " + what + " failed: HTTP " + resp.statusCode() + hint
            + (reason == null || reason.isBlank() ? "" : ": " + abbreviate(reason)));
    }

    private static String abbreviate(String s) {
        return s == null ? "" : s.length() > 500 ? s.substring(0, 500) + "…" : s;
    }

    private static String enc(String s) {
        return URLEncoder.encode(s, StandardCharsets.UTF_8).replace("+", "%20");
    }

    static SSLContext sslContext(WorkflowConfig config) {
        try {
            SSLContext ctx = SSLContext.getInstance("TLS");
            if (config.verifyTls() == false) {
                ctx.init(null, new TrustManager[] { new TrustAll() }, null);
            } else if (config.caCert() != null) {
                KeyStore ks = KeyStore.getInstance(KeyStore.getDefaultType());
                ks.load(null, null);
                int i = 0;
                for (Certificate c : CertificateFactory.getInstance("X.509")
                    .generateCertificates(new ByteArrayInputStream(config.caCert().getBytes(StandardCharsets.US_ASCII)))) {
                    ks.setCertificateEntry("kibana-ca-" + i++, c);
                }
                if (i == 0) {
                    throw new IllegalArgumentException("[ca_cert] holds no PEM certificate");
                }
                TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
                tmf.init(ks);
                ctx.init(null, tmf.getTrustManagers(), null);
            } else {
                ctx.init(null, null, null);
            }
            return ctx;
        } catch (GeneralSecurityException | IOException e) {
            throw new IllegalArgumentException("invalid TLS settings: " + e.getMessage(), e);
        }
    }

    /** Extended so the JDK skips its hostname check too. */
    private static final class TrustAll extends X509ExtendedTrustManager {
        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType, Socket socket) {}

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType, Socket socket) {}

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType, SSLEngine engine) {}

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType, SSLEngine engine) {}

        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType) {}

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType) {}

        @Override
        public X509Certificate[] getAcceptedIssuers() {
            return new X509Certificate[0];
        }
    }
}
