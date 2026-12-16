/*
 * Kibana Workflows connector for ES|QL Data Federation.
 */

package org.elasticsearch.xpack.esql.datasource.workflow;

import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;

/**
 * {@link StorageObject} with the parts of the SPI that differ between Elasticsearch releases
 * (Elasticsearch 9.5.7 up to 9.6.0). Build.gradle picks the compat source set by esVersion.
 */
interface CompatStorageObject extends StorageObject {

    @Override
    default StorageIdentity storageIdentity() {
        // Workflow output changes on every run, so never share cached state.
        return StorageIdentity.unique();
    }
}
