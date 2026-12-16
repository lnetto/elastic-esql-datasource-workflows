/*
 * Kibana Workflows connector for ES|QL Data Federation.
 */

package org.elasticsearch.xpack.esql.datasource.workflow;

import org.elasticsearch.xpack.esql.datasources.spi.ExternalClientException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;

/**
 * The error a failed run becomes. Elasticsearch passes an {@link ExternalClientException} on to the user with its
 * message, where other failures lose their cause; 9.6.0 builds that message from a condition and a detail code.
 * Build.gradle picks the compat source set by esVersion.
 */
final class CompatErrors {

    private CompatErrors() {}

    /** {@code status}: Kibana's HTTP status when Kibana refused, else 0. */
    static RuntimeException failed(StoragePath path, int status, String message) {
        ExternalException.Condition condition = switch (status) {
            case 401, 403 -> ExternalException.Condition.ACCESS_DENIED;
            case 404 -> ExternalException.Condition.OBJECT_NOT_FOUND;
            default -> ExternalException.Condition.METADATA_UNAVAILABLE;
        };
        return new ExternalClientException(condition, path, message, "");
    }
}
