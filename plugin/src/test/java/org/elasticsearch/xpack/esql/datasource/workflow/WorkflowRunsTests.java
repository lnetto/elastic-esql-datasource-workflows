/*
 * Kibana Workflows connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.workflow;

import org.elasticsearch.common.logging.LogConfigurator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

/** One run per query: planning and execution reads get the same bytes; users and datasets never share runs. */
class WorkflowRunsTests {

    static {
        // WorkflowRuns logs; outside an Elasticsearch node, logging needs setting up first
        LogConfigurator.configureESLogging();
    }

    private final AtomicLong now = new AtomicLong(1_000_000);
    private final AtomicInteger runs = new AtomicInteger();

    /** A workflow whose output changes size on every run: [1], [1,2], [1,2,3], … */
    private final Supplier<byte[]> growing = () -> {
        StringBuilder b = new StringBuilder("[");
        int n = runs.incrementAndGet();
        for (int i = 1; i <= n; i++) {
            b.append(i == 1 ? "" : ",").append(i);
        }
        return b.append(']').toString().getBytes(StandardCharsets.UTF_8);
    };

    @BeforeEach
    void fakeClock() {
        WorkflowRuns.clear();
        WorkflowRuns.clock = now::get;
    }

    @AfterEach
    void realClock() {
        WorkflowRuns.clock = System::currentTimeMillis;
        WorkflowRuns.clear();
    }

    @Test
    void planningReadsShareOneRunAndExecutionGetsItsBytes() {
        WorkflowRuns.Run first = WorkflowRuns.get("alice", "wf", -1, growing);
        now.addAndGet(200);
        WorkflowRuns.Run again = WorkflowRuns.get("alice", "wf", -1, growing);
        assertSame(first, again);
        now.addAndGet(200);
        WorkflowRuns.Run exec = WorkflowRuns.get("alice", "wf", first.bytes().length, growing);
        assertArrayEquals(first.bytes(), exec.bytes());
        assertEquals(1, runs.get());
    }

    @Test
    void aLaterQueryRunsAgainButExecutionStillFindsItsOwnRun() {
        WorkflowRuns.Run q1 = WorkflowRuns.get("alice", "wf", -1, growing);
        now.addAndGet(WorkflowRuns.REUSE_MILLIS + 1);
        WorkflowRuns.Run q2 = WorkflowRuns.get("alice", "wf", -1, growing);
        assertEquals(2, runs.get());
        // each query's execution read, by the length it planned with, gets its own run's bytes
        assertSame(q2, WorkflowRuns.get("alice", "wf", q2.bytes().length, growing));
        assertSame(q1, WorkflowRuns.get("alice", "wf", q1.bytes().length, growing));
        assertEquals(2, runs.get());
    }

    @Test
    void anExecutionReadWithNoMatchingRunRunsAgain() {
        WorkflowRuns.Run q1 = WorkflowRuns.get("alice", "wf", -1, growing);
        now.addAndGet(WorkflowRuns.KEEP_MILLIS + 1);
        WorkflowRuns.Run late = WorkflowRuns.get("alice", "wf", q1.bytes().length, growing);
        assertEquals(2, runs.get());
        assertEquals(q1.bytes().length + 2, late.bytes().length);
    }

    @Test
    void usersAndDatasetsNeverShareARun() {
        WorkflowRuns.get("alice", "wf", -1, growing);
        WorkflowRuns.get("bob", "wf", -1, growing);
        WorkflowRuns.get("alice", "other", -1, growing);
        assertEquals(3, runs.get());
    }

    @Test
    void noUserNoReuse() {
        WorkflowRuns.get(null, "wf", -1, growing);
        WorkflowRuns.get(null, "wf", -1, growing);
        assertEquals(2, runs.get());
    }
}
