/*
 * Kibana Workflows connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.workflow;

import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;

/**
 * Storage identity of a workflow dataset. It equals only itself: a workflow's output changes on every
 * run, so nothing cached under one read may answer another.
 *
 * <p>It also carries the dataset's settings. Core hands a format reader only a {@code StorageObject},
 * usually wrapped in decorators that expose byte streams and nothing else; every decorator delegates
 * {@code storageIdentity()}, which makes it the way {@link WorkflowFormatReader} learns which workflow to run.
 */
final class WorkflowIdentity implements StorageIdentity {

    private final WorkflowConfig config;

    WorkflowIdentity(WorkflowConfig config) {
        this.config = config;
    }

    WorkflowConfig config() {
        return config;
    }

    @Override
    public String toString() {
        return "WorkflowIdentity[" + config.kibanaUrl() + " " + config.workflow() + "]";
    }
}
