/*
 * Kibana Workflows connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.workflow;

import org.elasticsearch.xpack.esql.datasources.spi.FormatSpec;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;

import java.util.Set;

/**
 * The parts of the datasource SPI that differ between Elasticsearch releases (9.6.0 and later).
 * Build.gradle picks one src/compat/es-&lt;first version&gt; directory by esVersion.
 */
final class Compat {

    private Compat() {}

    /** A format with no file extensions: chosen only by a dataset's format setting. */
    static FormatSpec formatSpec(String format) {
        return new FormatSpec(format, Set.of(), Set.of(), null);
    }

    abstract static class Provider implements StorageProvider {
        @Override
        public StorageChildren listChildren(StoragePath prefix, int limit) {
            return null;    // a workflow has no directory to list
        }
    }
}
