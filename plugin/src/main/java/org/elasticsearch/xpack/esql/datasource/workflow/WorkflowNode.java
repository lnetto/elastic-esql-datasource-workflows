/*
 * Kibana Workflows connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.workflow;

import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.rest.RestController;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSource;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceMetadata;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * This node's thread context (where ES|QL keeps the querying user's authentication), its REST
 * controller (where the _security API handlers are) and its cluster service (where the data sources are).
 * Set when the plugin's components and REST handlers are created.
 */
final class WorkflowNode {

    /** Where Elasticsearch security keeps the authenticated identity of the current request. */
    static final String AUTHENTICATION_HEADER = "_xpack_security_authentication";

    private static volatile ThreadContext threadContext;
    private static volatile RestController restController;
    private static volatile NamedXContentRegistry xContentRegistry = NamedXContentRegistry.EMPTY;
    private static volatile ClusterService clusterService;
    /** The two halves of {@link KibanaUrlPolicy}, each kept up to date with its cluster setting. */
    private static volatile List<String> allowedKibanaHosts = List.of();
    private static volatile boolean allowInsecureHttp = false;

    private WorkflowNode() {}

    static void init(ThreadContext tc, NamedXContentRegistry registry, ClusterService cs) {
        threadContext = tc;
        xContentRegistry = registry;
        clusterService = cs;
    }

    /** Which Kibana URLs this cluster allows, as its settings stand now. */
    static KibanaUrlPolicy urlPolicy() {
        return KibanaUrlPolicy.of(allowedKibanaHosts, allowInsecureHttp);
    }

    static void allowedKibanaHosts(List<String> patterns) {
        allowedKibanaHosts = List.copyOf(patterns);
    }

    static void allowInsecureHttp(boolean allow) {
        allowInsecureHttp = allow;
    }

    /** Request bodies (e.g. a _search query) parse with the node's registry of query/aggregation types. */
    static NamedXContentRegistry xContentRegistry() {
        return xContentRegistry;
    }

    static void init(RestController rc) {
        restController = rc;
    }

    static ThreadContext threadContext() {
        ThreadContext tc = threadContext;
        if (tc == null) {
            throw new IllegalStateException("esql-datasource-workflow isn't initialised on this node");
        }
        return tc;
    }

    static RestController restController() {
        RestController rc = restController;
        if (rc == null) {
            throw new IllegalStateException("esql-datasource-workflow has no REST controller on this node");
        }
        return rc;
    }

    /** The settings of every {@code workflow} data source, as stored: what a cluster administrator set. */
    static List<Map<String, Object>> dataSources() {
        ClusterService cs = clusterService;
        if (cs == null) {
            throw new IllegalStateException("esql-datasource-workflow isn't initialised on this node");
        }
        List<Map<String, Object>> out = new ArrayList<>();
        for (ProjectMetadata project : cs.state().metadata().projects().values()) {
            for (DataSource ds : DataSourceMetadata.get(project).dataSources().values()) {
                if (WorkflowConfig.TYPE.equals(ds.type())) {
                    Map<String, Object> settings = new HashMap<>();
                    ds.settings().asMap().forEach((k, v) -> settings.put(k, v.rawValue()));
                    out.add(settings);
                }
            }
        }
        return out;
    }

    /** Who is calling (Elasticsearch's serialized authentication), or null with security off. */
    static String identity() {
        return threadContext().getHeader(AUTHENTICATION_HEADER);
    }
}
