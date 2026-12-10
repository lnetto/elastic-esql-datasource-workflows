/*
 * Kibana Workflows connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.workflow;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

/**
 * The two things a query needs from a workflow: its columns, then its rows.
 *
 * <p>The columns come from the workflow's latest completed run, so planning a query never runs the
 * workflow. When it has never completed, {@link #columns} runs it once and keeps that run for the query
 * being planned, so the workflow still runs once per query.
 */
final class WorkflowRuns {

    static final long FRESH_MILLIS = TimeUnit.SECONDS.toMillis(60);

    private record Fresh(Map<String, Object> execution, long expiresAt) {}

    /** A run made while resolving columns, handed to the query's read instead of running again. */
    private static final Map<String, Fresh> FRESH = new ConcurrentHashMap<>();

    private WorkflowRuns() {}

    /** The dataset's columns, from the latest completed run (running the workflow only if there is none). */
    static List<Attribute> columns(WorkflowConfig config) {
        Map<String, Object> exec;
        try (KibanaClient client = new KibanaClient(config)) {
            String id = client.workflowId();
            exec = client.latestCompleted(id);
            if (exec == null) {
                exec = client.await(client.run(id));
                FRESH.values().removeIf(f -> f.expiresAt() <= System.currentTimeMillis());
                FRESH.put(freshKey(config), new Fresh(exec, System.currentTimeMillis() + FRESH_MILLIS));
            }
        }
        WorkflowOutput.Table table = table(config, exec);
        if (table.columns().isEmpty()) {
            throw new IllegalStateException("workflow [" + config.workflow() + "]'s latest run produced no columns"
                + (config.step() == null ? "; pick the step with [step]" : "") + (config.path() == null ? " or the rows with [path]" : ""));
        }
        return attributes(table);
    }

    /** Runs the workflow (or takes the run {@link #columns} just made) and returns its output as a table. */
    static WorkflowOutput.Table run(WorkflowConfig config) {
        Fresh f = FRESH.remove(freshKey(config));
        Map<String, Object> exec = f != null && f.expiresAt() > System.currentTimeMillis() ? f.execution() : null;
        if (exec == null) {
            try (KibanaClient client = new KibanaClient(config)) {
                exec = client.await(client.run(client.workflowId()));
            }
        }
        return table(config, exec);
    }

    static List<Attribute> attributes(WorkflowOutput.Table table) {
        List<Attribute> attributes = new ArrayList<>(table.columns().size());
        for (WorkflowOutput.Column c : table.columns()) {
            attributes.add(new ReferenceAttribute(Source.EMPTY, null, c.name(), c.type(), Nullability.TRUE, null, false));
        }
        return attributes;
    }

    private static WorkflowOutput.Table table(WorkflowConfig config, Map<String, Object> exec) {
        return WorkflowOutput.toTable(WorkflowOutput.stepOutput(exec, config.step()), config.path());
    }

    /** Per dataset and per user: one user's run never answers another's query. */
    private static String freshKey(WorkflowConfig config) {
        return config.cacheKey() + "|" + Json.sha256(String.valueOf(WorkflowNode.identity()));
    }
}
