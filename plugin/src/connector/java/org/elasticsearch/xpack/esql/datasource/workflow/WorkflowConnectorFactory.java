/*
 * Kibana Workflows connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.workflow;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.datasources.spi.ConfigKeyValidator;
import org.elasticsearch.xpack.esql.datasources.spi.Connector;
import org.elasticsearch.xpack.esql.datasources.spi.ConnectorFactory;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;

import java.util.List;
import java.util.Map;

/**
 * Resolves a workflow dataset's columns and opens connectors.
 *
 * <p>Elasticsearch before 9.5.7 only; see {@link WorkflowRuns} for where the columns come from.
 */
final class WorkflowConnectorFactory implements ConnectorFactory {

    @Override
    public String type() {
        return WorkflowConfig.TYPE;
    }

    @Override
    public boolean canHandle(String location) {
        return WorkflowConfig.handles(location);
    }

    @Override
    public void validateConfig(String location, Map<String, Object> config) {
        ConfigKeyValidator.check(WorkflowConfig.effective(config), List.of(WorkflowConfig.CONFIG_KEYS));
        WorkflowConfig.parse(location, config);
    }

    @Override
    public SourceMetadata resolveMetadata(String location, Map<String, Object> rawConfig) {
        List<Attribute> attributes = WorkflowRuns.columns(WorkflowConfig.parse(location, rawConfig));
        // sourceType must be the URI scheme: the operator registries key connectors by scheme.
        return new SimpleSourceMetadata(attributes, WorkflowConfig.SCHEME, location, null, null, Map.of(),
            WorkflowConfig.resolved(location, rawConfig));
    }

    @Override
    public Connector open(Map<String, Object> rawConfig) {
        return new WorkflowConnector(WorkflowConfig.parse(null, rawConfig));
    }
}
