/*
 * Kibana Workflows connector for ES|QL Data Federation.
 */

package org.elasticsearch.xpack.esql.datasource.workflow;

import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.datasources.StorageIterator;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.time.Instant;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * {@link StorageProvider} for {@code workflow://}: an object is the output of one run of the workflow, as JSON (the
 * chosen step's output), run as the user running the query when the query first reads it ({@link WorkflowRuns}).
 * {@link WorkflowFormatReader} turns it into rows.
 */
public final class WorkflowStorageProvider implements CompatStorageProvider {

    static StorageProviderFactory factory() {
        return StorageProviderFactory.of(
            () -> new WorkflowStorageProvider(Map.of()),
            // every setting but path shapes the run; path is the format reader's
            config -> Configured.fromKnownSubset(config, config, WorkflowConfig.RUN_KEYS),
            WorkflowStorageProvider::new
        );
    }

    private final Map<String, Object> config;

    WorkflowStorageProvider(Map<String, Object> config) {
        this.config = config == null ? Map.of() : config;
    }

    @Override
    public StorageObject newObject(StoragePath path) {
        return object(path, -1, null);
    }

    @Override
    public StorageObject newObject(StoragePath path, long length) {
        return object(path, length, null);
    }

    @Override
    public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
        return object(path, length, lastModified);
    }

    private StorageObject object(StoragePath path, long length, Instant lastModified) {
        validateScheme(path);
        WorkflowConfig parsed;
        try {
            parsed = WorkflowConfig.parse(path.toString(), config);
            // before anything is run or any key made: the Kibana must be one a data source names
            parsed.requireDataSource(WorkflowNode.dataSources());
            // and one this cluster allows now, whatever it allowed when the data source was created
            WorkflowNode.urlPolicy().check(parsed.kibanaUrl());
        } catch (IllegalArgumentException | IllegalStateException e) {
            throw CompatErrors.failed(path, 0, e.getMessage());
        }
        return new RunObject(path, parsed, length, lastModified);
    }

    @Override
    public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
        throw new UnsupportedOperationException("a workflow:// resource is one workflow, not a directory");
    }

    @Override
    public boolean exists(StoragePath path) {
        validateScheme(path);
        // the workflow is looked up, as the querying user, when it is run
        return true;
    }

    @Override
    public List<String> supportedSchemes() {
        return List.of(WorkflowConfig.SCHEME);
    }

    @Override
    public boolean supportsStableMetadata() {
        // Every run is new output; never cache a schema or a listing under it.
        return false;
    }

    @Override
    public void close() {}

    private static void validateScheme(StoragePath path) {
        String scheme = path.scheme().toLowerCase(Locale.ROOT);
        if (WorkflowConfig.SCHEME.equals(scheme) == false) {
            throw new IllegalArgumentException("WorkflowStorageProvider only supports workflow://, got: " + scheme);
        }
    }

    /**
     * One run's output. The run is made (or taken from {@link WorkflowRuns}) on first read, in the reading thread's
     * context, which is the querying user's.
     */
    static final class RunObject implements CompatStorageObject {
        private final StoragePath path;
        private final WorkflowConfig config;
        private final long knownLength;
        private final Instant knownLastModified;
        private WorkflowRuns.Run run;

        RunObject(StoragePath path, WorkflowConfig config, long knownLength, Instant knownLastModified) {
            this.path = path;
            this.config = config;
            this.knownLength = knownLength;
            this.knownLastModified = knownLastModified;
        }

        private synchronized WorkflowRuns.Run run() {
            if (run == null) {
                WorkflowRuns.Run r;
                try {
                    r = WorkflowRuns.get(config, knownLength);
                } catch (KibanaClient.Cancelled e) {
                    // the query's own cancellation, not a failure of the dataset
                    throw new TaskCancelledException(e.getMessage());
                } catch (KibanaClient.Refused e) {
                    // an error type Elasticsearch passes on with its message, so the user sees Kibana's own reason
                    throw CompatErrors.failed(path, e.status, e.getMessage());
                } catch (IllegalArgumentException | IllegalStateException e) {
                    throw CompatErrors.failed(path, 0, e.getMessage());
                }
                if (knownLength >= 0 && r.bytes().length != knownLength) {
                    throw CompatErrors.failed(path, 0, "workflow [" + config.workflow() + "]'s run for this query is gone (it is "
                        + "kept " + WorkflowRuns.KEEP_MILLIS / 1000 + "s, on the node that planned the query) and a new run's output "
                        + "differs; run the query again");
                }
                run = r;
            }
            return run;
        }

        @Override
        public InputStream newStream(long position, long length) throws IOException {
            // The whole output, whatever length is asked for: it is one JSON document, read whole, never split.
            byte[] b = run().bytes();
            int from = (int) Math.min(Math.max(0, position), b.length);
            return new ByteArrayInputStream(b, from, b.length - from);
        }

        @Override
        public long length() {
            return knownLength >= 0 ? knownLength : run().bytes().length;
        }

        @Override
        public Instant lastModified() {
            return knownLastModified != null ? knownLastModified : run().at();
        }

        @Override
        public boolean exists() {
            return true;
        }

        @Override
        public StoragePath path() {
            return path;
        }
    }
}
