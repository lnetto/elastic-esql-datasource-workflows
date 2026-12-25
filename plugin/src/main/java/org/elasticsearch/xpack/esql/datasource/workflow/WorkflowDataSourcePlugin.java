/*
 * Kibana Workflows connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.workflow;

import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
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
 * Registers the Kibana Workflows data source for ES|QL: {@code FROM <dataset>} runs the dataset's workflow
 * through Kibana's Workflows API and returns its output as rows. Scheme {@code workflow://},
 * data source type {@code workflow}, dataset format {@code workflow}.
 *
 * <p>Datasets are read through Elasticsearch's file source: {@link WorkflowStorageProvider} serves a run's output and
 * {@link WorkflowFormatReader} turns it into rows. Elasticsearch 9.5.6 and later refuse a connector for
 * {@code FROM <dataset>} (elastic/elasticsearch#162545), and the file source works on every supported version.
 *
 * <p>Requires {@code esql.federation.enabled: true} on every node.
 */
public class WorkflowDataSourcePlugin extends Plugin implements DataSourcePlugin, ActionPlugin {

    private static final Set<String> SCHEMES = Set.of(WorkflowConfig.SCHEME);

    /**
     * The Kibana hosts a data source may name ({@link KibanaUrlPolicy}); empty allows any. Dynamic, so it can be set
     * with the cluster settings API where elasticsearch.yml is out of reach. A pattern that isn't a host is refused
     * when the setting is set.
     */
    static final Setting<List<String>> ALLOWED_KIBANA_HOSTS = Setting.listSetting(
        KibanaUrlPolicy.ALLOWED_HOSTS_SETTING,
        List.of(),
        pattern -> {
            KibanaUrlPolicy.HostPattern.parse(pattern);
            return pattern;
        },
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /** Whether a data source's {@code kibana_url} may be http, which sends the querying user's key in clear text. */
    static final Setting<Boolean> ALLOW_INSECURE_HTTP = Setting.boolSetting(
        KibanaUrlPolicy.ALLOW_INSECURE_HTTP_SETTING,
        false,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    @Override
    public List<Setting<?>> getSettings() {
        return List.of(ALLOWED_KIBANA_HOSTS, ALLOW_INSECURE_HTTP);
    }

    @Override
    public Collection<?> createComponents(PluginServices services) {
        WorkflowNode.init(services.threadPool().getThreadContext(), services.xContentRegistry(), services.clusterService());
        ClusterSettings clusterSettings = services.clusterService().getClusterSettings();
        clusterSettings.initializeAndWatch(ALLOWED_KIBANA_HOSTS, WorkflowNode::allowedKibanaHosts);
        clusterSettings.initializeAndWatch(ALLOW_INSECURE_HTTP, WorkflowNode::allowInsecureHttp);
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
        return SCHEMES;
    }

    @Override
    public Map<String, StorageProviderFactory> storageProviders(Settings settings) {
        return Map.of(WorkflowConfig.SCHEME, WorkflowStorageProvider.factory());
    }

    @Override
    public Map<String, FormatReaderFactory> formatReaders(Settings settings) {
        return Map.of(WorkflowFormatReader.FORMAT, (s, blockFactory) -> new WorkflowFormatReader(blockFactory, null, null));
    }

    @Override
    public Set<FormatSpec> formatSpecs() {
        return Set.of(CompatFormats.spec(WorkflowFormatReader.FORMAT, WorkflowConfig.READER_KEYS));
    }

    @Override
    public Map<String, DataSourceValidator> datasourceValidators(Settings settings) {
        DataSourceValidator validator = new WorkflowDataSourceValidator();
        return Map.of(validator.type(), validator);
    }
}
