/*
 * Kibana Workflows connector for ES|QL Data Federation.
 */

package org.elasticsearch.xpack.esql.datasource.workflow;

import org.elasticsearch.http.HttpRequest;

/**
 * {@link HttpRequest} with the parts of the API that differ between Elasticsearch releases
 * (Elasticsearch 9.5.7 up to 9.6.0). Build.gradle picks the compat source set by esVersion.
 */
interface CompatHttpRequest extends HttpRequest {}
