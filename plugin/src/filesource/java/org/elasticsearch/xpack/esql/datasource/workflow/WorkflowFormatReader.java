/*
 * Kibana Workflows connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.workflow;

import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractor;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.NullSpliceRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;

/**
 * Format reader for format {@code workflow}: "reads" a {@code workflow://} object by running the
 * workflow as the querying user (once per query), waiting for it, and paging over its output's rows.
 * It never touches the object's byte stream; the settings come from its {@link WorkflowIdentity}.
 */
final class WorkflowFormatReader implements FormatReader {

    /** Positions per page when no column is read (e.g. {@code STATS COUNT(*)}): pages carry no blocks. */
    private static final int COUNT_ONLY_PAGE_POSITIONS = 1 << 20;

    private final BlockFactory blockFactory;
    /** The columns the query was planned with, when core passes them on. */
    private final List<Attribute> schema;

    WorkflowFormatReader(BlockFactory blockFactory, List<Attribute> schema) {
        this.blockFactory = blockFactory;
        this.schema = schema;
    }

    private static WorkflowConfig config(StorageObject object) {
        if (object.storageIdentity() instanceof WorkflowIdentity identity) {
            return identity.config();
        }
        throw new IllegalArgumentException("format [workflow] can only read workflow:// locations, got [" + object.path() + "]");
    }

    @Override
    public SourceMetadata metadata(StorageObject object) {
        return new SimpleSourceMetadata(WorkflowRuns.columns(config(object)), formatName(), object.path().toString());
    }

    @Override
    public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
        WorkflowOutput.Table table = WorkflowRuns.run(config(object));
        int limit = context.rowLimit();
        long rowLimit = limit == NO_LIMIT || limit < 0 ? -1 : limit;

        // Types: as planned if core says, else as this run's values have them.
        Map<String, Attribute> known = new HashMap<>();
        WorkflowRuns.attributes(table).forEach(a -> known.put(a.name(), a));
        if (schema != null) {
            schema.forEach(a -> known.put(a.name(), a));
        }
        if (context.readSchema() != null) {
            context.readSchema().forEach(a -> known.put(a.name(), a));
        }
        List<String> names = context.projectedColumns();
        if (names == null) {
            List<Attribute> all = context.readSchema() != null ? context.readSchema() : schema != null ? schema : WorkflowRuns.attributes(table);
            names = all.stream().map(Attribute::name).toList();
        }
        List<Attribute> attributes = new ArrayList<>(names.size());
        for (String name : names) {
            // the synthetic row-position column is spliced back in as nulls by rowPositionStrategy()
            if (ColumnExtractor.ROW_POSITION_COLUMN.equals(name) == false) {
                Attribute a = known.get(name);
                if (a == null) {
                    throw new IllegalStateException("workflow [" + config(object).workflow() + "] has no column [" + name + "]");
                }
                attributes.add(a);
            }
        }
        if (attributes.isEmpty()) {
            long rows = table.rows().size();
            return new CountOnly(rowLimit < 0 ? rows : Math.min(rows, rowLimit));
        }
        WorkflowResultCursor cursor = new WorkflowResultCursor(table.rows(), attributes, blockFactory, context.batchSize(), rowLimit);
        return new CloseableIterator<>() {
            @Override
            public boolean hasNext() {
                return cursor.hasNext();
            }

            @Override
            public Page next() {
                return cursor.next();
            }

            @Override
            public void close() {
                cursor.close();
            }
        };
    }

    @Override
    public FormatReader withSchema(List<Attribute> schema) {
        return new WorkflowFormatReader(blockFactory, schema);
    }

    @Override
    public String formatName() {
        return WorkflowDataSourcePlugin.DATASET_FORMAT;
    }

    @Override
    public List<String> fileExtensions() {
        return List.of();
    }

    @Override
    public Configured<FormatReader> withConfigTrackingConsumedKeys(Map<String, Object> config) {
        // No format options: every setting is claimed by the storage provider.
        return Configured.empty(this);
    }

    @Override
    public boolean supportsWholeFileCompression() {
        return false;
    }

    @Override
    public RowPositionStrategy rowPositionStrategy() {
        return new NullSpliceRowPositionStrategy(blockFactory, "a workflow's output has no stable row position");
    }

    @Override
    public void close() {}

    /** Pages with positions but no blocks. */
    private static final class CountOnly implements CloseableIterator<Page> {
        private long remaining;

        CountOnly(long rows) {
            this.remaining = rows;
        }

        @Override
        public boolean hasNext() {
            return remaining > 0;
        }

        @Override
        public Page next() {
            if (remaining <= 0) {
                throw new NoSuchElementException();
            }
            int positions = (int) Math.min(remaining, COUNT_ONLY_PAGE_POSITIONS);
            remaining -= positions;
            return new Page(positions);
        }

        @Override
        public void close() {}
    }
}
