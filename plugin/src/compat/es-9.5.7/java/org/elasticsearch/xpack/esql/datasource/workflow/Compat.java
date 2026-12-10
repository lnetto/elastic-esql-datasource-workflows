/*
 * Kibana Workflows connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.workflow;

import org.elasticsearch.xpack.esql.datasources.spi.FormatSpec;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;

import java.util.Set;

/**
 * The parts of the datasource SPI that differ between Elasticsearch releases (9.5.7).
 * Build.gradle picks one src/compat/es-&lt;first version&gt; directory by esVersion.
 */
final class Compat {

    private Compat() {}

    /** A format with no file extensions: chosen only by a dataset's format setting. */
    static FormatSpec formatSpec(String format) {
        return new FormatSpec(format, Set.of(), Set.of());
    }

    abstract static class Provider implements StorageProvider {}
}
