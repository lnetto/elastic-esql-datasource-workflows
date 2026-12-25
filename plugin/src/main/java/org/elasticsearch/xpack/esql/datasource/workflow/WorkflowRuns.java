/*
 * Kibana Workflows connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.workflow;

import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * One workflow run per query, read by every part of the query that reads the dataset.
 *
 * <p>Elasticsearch reads a {@code workflow://} object while planning the query (for its columns and its length,
 * sometimes more than once) and again while running it (for its rows), and from 9.6.0 checks that the second read has
 * exactly the length the first one saw. So the first read runs the workflow and keeps the output here, and later reads
 * of the same query get the same bytes:
 * <ul>
 *   <li>a read that knows the length the query planned with (execution) gets the run with that length;</li>
 *   <li>a read that doesn't (planning) gets a run made in the last {@link #REUSE_MILLIS}, else runs the workflow.</li>
 * </ul>
 * Runs are kept per user (a digest of who they are) and per dataset settings, so one user's run never answers another
 * user's query; with no user there is no reuse. The handoff is in this node's memory: on a multi-node cluster, a
 * query planned on one node and read on another runs the workflow again there (and fails if the output's length
 * changed). Two queries by the same user on the same dataset within {@link #REUSE_MILLIS} share a run.
 *
 * <p>Takes up the never-completed-workflow handoff of iamhowardtheduck's PR #1, applied to every run.
 */
final class WorkflowRuns {

    /** How recent a run a planning read reuses: a query plans well within it once its run is done. */
    static final long REUSE_MILLIS = 5_000;
    /** How long a run is kept for its query's execution reads. */
    static final long KEEP_MILLIS = 60_000;
    /** Runs kept per user and dataset. */
    static final int KEEP_RUNS = 4;

    /** A run's output (the chosen step's, as JSON) and when it was made. */
    record Run(byte[] bytes, Instant at) {}

    /** Per user and dataset: recent runs, newest first. Replaced whole, under the key's lock. */
    private static final Map<String, List<Run>> RECENT = new ConcurrentHashMap<>();
    private static final Map<String, Object> LOCKS = new ConcurrentHashMap<>();

    private static final Logger LOGGER = LogManager.getLogger(WorkflowRuns.class);

    static LongSupplier clock = System::currentTimeMillis;

    private WorkflowRuns() {}

    /** The run for this read of the dataset; {@code knownLength} is the length the query planned with, or -1. */
    static Run get(WorkflowConfig config, long knownLength) {
        return get(WorkflowNode.identity(), config.runKey(), knownLength, () -> runNow(config));
    }

    static Run get(String identity, String runKey, long knownLength, Supplier<byte[]> runner) {
        if (identity == null) {
            return new Run(runner.get(), Instant.ofEpochMilli(clock.getAsLong()));
        }
        String key = Json.sha256(identity) + "|" + runKey;
        synchronized (LOCKS.computeIfAbsent(key, k -> new Object())) {
            long now = clock.getAsLong();
            RECENT.values().removeIf(runs -> runs.isEmpty() || now - runs.get(0).at().toEpochMilli() > KEEP_MILLIS);
            List<Run> runs = RECENT.getOrDefault(key, List.of());
            for (Run r : runs) {
                long age = now - r.at().toEpochMilli();
                if (age <= KEEP_MILLIS && (knownLength >= 0 ? r.bytes().length == knownLength : age <= REUSE_MILLIS)) {
                    LOGGER.debug("[{}] read (planned length {}) takes the run of {} bytes made {} ms ago", runKey, knownLength,
                        r.bytes().length, age);
                    return r;
                }
            }
            long start = clock.getAsLong();
            byte[] bytes = runner.get();
            LOGGER.debug("[{}] read (planned length {}) ran the workflow: {} bytes in {} ms", runKey, knownLength, bytes.length,
                clock.getAsLong() - start);
            Run fresh = new Run(bytes, Instant.ofEpochMilli(clock.getAsLong()));
            List<Run> kept = new ArrayList<>(KEEP_RUNS);
            kept.add(fresh);
            for (Run r : runs) {
                if (kept.size() < KEEP_RUNS && now - r.at().toEpochMilli() <= KEEP_MILLIS) {
                    kept.add(r);
                }
            }
            RECENT.put(key, List.copyOf(kept));
            return fresh;
        }
    }

    /**
     * Runs the workflow as the querying user, waits for it, and returns the chosen step's output as JSON. However the
     * wait ends (output, a failed run, the timeout, the query's cancellation), closing the client invalidates the
     * user's key and ends the HTTP client. Runs on the thread Elasticsearch reads the dataset on, which is where
     * {@link QueryCancellation} can tell whether the query was cancelled.
     */
    static byte[] runNow(WorkflowConfig config) {
        try (KibanaClient client = KibanaClient.forQuery(config, QueryCancellation::isCancelled)) {
            Map<String, Object> exec = client.await(client.run(client.workflowId()));
            return Json.write(WorkflowOutput.stepOutput(exec, config.step())).getBytes(StandardCharsets.UTF_8);
        }
    }

    /** Forgets every run (tests). */
    static void clear() {
        RECENT.clear();
    }
}
