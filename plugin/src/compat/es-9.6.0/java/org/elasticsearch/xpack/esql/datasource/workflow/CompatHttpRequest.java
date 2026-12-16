/*
 * Kibana Workflows connector for ES|QL Data Federation.
 */

package org.elasticsearch.xpack.esql.datasource.workflow;

import org.elasticsearch.http.HttpRequest;

/**
 * {@link HttpRequest} with the parts of the API that differ between Elasticsearch releases
 * (Elasticsearch 9.6.0 and later). Build.gradle picks the compat source set by esVersion.
 */
interface CompatHttpRequest extends HttpRequest {

    @Override
    default String getScheme() {
        // Dispatched in-process; it never crosses a TLS listener.
        return "http";
    }
}
