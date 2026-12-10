/*
 * Kibana Workflows connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.workflow;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.xpack.esql.datasources.StorageIterator;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIdentity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;

import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * {@link StorageProvider} for {@code workflow://<name or id>}.
 *
 * <p>A workflow is not a byte stream. The file source needs an object for the location and an identity;
 * the object's {@link WorkflowIdentity} carries the dataset's settings to {@link WorkflowFormatReader},
 * which runs the workflow. The provider claims every setting of the data source and the dataset.
 */
final class WorkflowStorageProvider extends Compat.Provider {

    private final Map<String, Object> config;

    WorkflowStorageProvider(Map<String, Object> config) {
        this.config = config == null ? Map.of() : new HashMap<>(config);
    }

    static StorageProviderFactory factory() {
        return new StorageProviderFactory() {
            @Override
            public StorageProvider create(Settings settings) {
                return new WorkflowStorageProvider(Map.of());
            }

            @Override
            public Configured<StorageProvider> createTrackingConsumedKeys(Settings settings, Map<String, Object> config) {
                // No secrets: the key that runs the workflow is made per query, for whoever is querying.
                return Configured.fromKnownSubset(new WorkflowStorageProvider(config), config, WorkflowConfig.CONFIG_KEYS);
            }
        };
    }

    private StorageObject object(StoragePath path, long length, Instant lastModified) {
        if (WorkflowConfig.SCHEME.equalsIgnoreCase(path.scheme()) == false) {
            throw new IllegalArgumentException("WorkflowStorageProvider only supports workflow://, got: " + path.scheme());
        }
        return new WorkflowObject(path, new WorkflowIdentity(WorkflowConfig.parse(path.toString(), config)), length, lastModified);
    }

    @Override
    public StorageObject newObject(StoragePath path) {
        return object(path, 0L, null);
    }

    @Override
    public StorageObject newObject(StoragePath path, long length) {
        return object(path, length, null);
    }

    @Override
    public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
        return object(path, length, lastModified);
    }

    @Override
    public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
        throw new UnsupportedOperationException("a workflow has no directory to list");
    }

    @Override
    public boolean exists(StoragePath path) {
        // The workflow is looked up for real, as the querying user, when its columns are resolved.
        return true;
    }

    @Override
    public List<String> supportedSchemes() {
        return List.of(WorkflowConfig.SCHEME);
    }

    @Override
    public boolean supportsStableMetadata() {
        // Workflow output changes on every run; never cache under a stale identity.
        return false;
    }

    @Override
    public void close() {}

    private record WorkflowObject(StoragePath path, WorkflowIdentity identity, long knownSize, Instant knownLastModified)
        implements
            StorageObject {

        @Override
        public StorageIdentity storageIdentity() {
            return identity;
        }

        @Override
        public void attachMetrics(ExternalSourceMetrics metrics, String scheme) {}

        @Override
        public InputStream newStream(long position, long length) throws IOException {
            throw new IOException("workflows are run by format [workflow], not read as byte streams");
        }

        @Override
        public long length() {
            return knownSize;
        }

        @Override
        public Instant lastModified() {
            return knownLastModified;
        }

        @Override
        public boolean exists() {
            return true;
        }
    }
}
