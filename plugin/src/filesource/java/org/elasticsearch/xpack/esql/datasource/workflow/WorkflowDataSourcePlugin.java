/*
 * Kibana Workflows connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.workflow;

import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.features.NodeFeature;
import org.elasticsearch.plugins.ActionPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestHandler;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceValidator;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReaderFactory;
import org.elasticsearch.xpack.esql.datasources.spi.FormatSpec;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;

import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Registers the Kibana Workflows connector for ES|QL: {@code FROM <dataset>} runs the dataset's workflow
 * through Kibana's Workflows API and returns its output as rows. Scheme {@code workflow://},
 * data source type {@code workflow}.
 *
 * <p>Elasticsearch 9.5.7 and later. Core reads a registered dataset only through its file source, so the
 * plugin is a {@link WorkflowStorageProvider} for the scheme plus a {@link WorkflowFormatReader}
 * registered as format {@code workflow}; the dataset validator stamps that format on every dataset.
 * (Before 9.5.7 the plugin is a connector: see {@code src/connector}.)
 *
 * <p>Requires {@code esql.federation.enabled: true} on every node.
 */
public class WorkflowDataSourcePlugin extends Plugin implements DataSourcePlugin, ActionPlugin {

    /** The format every workflow dataset is stored with. */
    static final String DATASET_FORMAT = "workflow";

    @Override
    public Collection<?> createComponents(PluginServices services) {
        WorkflowNode.init(services.threadPool().getThreadContext(), services.xContentRegistry());
        return List.of();
    }

    /** Registers nothing: this is how a plugin gets the node's REST controller, to make the querying user's key. */
    @Override
    public Collection<RestHandler> getRestHandlers(
        RestHandlersServices services,
        Supplier<DiscoveryNodes> nodesInCluster,
        Predicate<NodeFeature> clusterSupportsFeature
    ) {
        WorkflowNode.init(services.restController());
        return List.of();
    }

    @Override
    public Set<String> supportedSchemes() {
        return Set.of(WorkflowConfig.SCHEME);
    }

    @Override
    public Map<String, StorageProviderFactory> storageProviders(Settings settings) {
        return Map.of(WorkflowConfig.SCHEME, WorkflowStorageProvider.factory());
    }

    @Override
    public Set<FormatSpec> formatSpecs() {
        // No file extensions: the format is chosen only by the dataset's format setting.
        return Set.of(Compat.formatSpec(DATASET_FORMAT));
    }

    @Override
    public Map<String, FormatReaderFactory> formatReaders(Settings settings) {
        return Map.of(DATASET_FORMAT, (s, blockFactory) -> new WorkflowFormatReader(blockFactory, null));
    }

    @Override
    public Map<String, DataSourceValidator> datasourceValidators(Settings settings) {
        DataSourceValidator validator = new WorkflowDataSourceValidator();
        return Map.of(validator.type(), validator);
    }
}
