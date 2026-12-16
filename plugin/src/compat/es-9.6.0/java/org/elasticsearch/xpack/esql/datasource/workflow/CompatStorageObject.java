/*
 * Kibana Workflows connector for ES|QL Data Federation.
 */

package org.elasticsearch.xpack.esql.datasource.workflow;

import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;

/**
 * {@link StorageObject} with the parts of the SPI that differ between Elasticsearch releases
 * (Elasticsearch 9.6.0 and later). Build.gradle picks the compat source set by esVersion.
 */
interface CompatStorageObject extends StorageObject {

    @Override
    default StorageIdentity storageIdentity() {
        // Every run is new output, so never share cached state.
        return StorageIdentity.unique();
    }

    @Override
    default void attachMetrics(ExternalSourceMetrics metrics, String scheme) {
        // Bytes come from memory (a run kept for the query), so no I/O counters to publish.
    }
}
