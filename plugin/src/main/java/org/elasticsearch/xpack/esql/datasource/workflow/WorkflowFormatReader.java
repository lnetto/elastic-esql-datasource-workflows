/*
 * Kibana Workflows connector for ES|QL Data Federation.
 */

package org.elasticsearch.xpack.esql.datasource.workflow;

import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Reads a {@code workflow://} object, one run's output as JSON, as rows ({@link WorkflowOutput}). Elasticsearch 9.5.6
 * and later read a registered dataset only through their file source (a storage provider plus a format reader), so
 * this is how datasets are served on every version; the validator stores {@code format: workflow} on every dataset so
 * the file source picks this reader.
 *
 * <p>Rows always come out in the columns and types the query was planned with: a column the output lacks is null,
 * a value that doesn't convert to the planned type is null, and no rows is no pages.
 */
final class WorkflowFormatReader implements CompatFormatReader {

    static final String FORMAT = "workflow";

    private final BlockFactory blockFactory;
    private final String path;
    /** The columns the query was planned with, when the file source passes them on ({@link #withSchema}). */
    private final List<Attribute> schema;

    WorkflowFormatReader(BlockFactory blockFactory, String path, List<Attribute> schema) {
        this.blockFactory = blockFactory;
        this.path = path;
        this.schema = schema;
    }

    @Override
    public SourceMetadata metadata(StorageObject object) throws IOException {
        WorkflowOutput.Table table = table(object);
        List<Attribute> attributes = new ArrayList<>(table.columns().size());
        for (WorkflowOutput.Column c : table.columns()) {
            attributes.add(attribute(c.name(), c.type()));
        }
        return new SimpleSourceMetadata(attributes, FORMAT, object.path().toString());
    }

    @Override
    public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
        WorkflowOutput.Table table = table(object);
        List<Attribute> planned = context.readSchema() != null && context.readSchema().isEmpty() == false ? context.readSchema() : schema;
        List<Attribute> attributes = columns(planned, context.projectedColumns(), table);
        int limit = context.rowLimit();
        WorkflowResultCursor cursor = new WorkflowResultCursor(table.rows(), attributes, blockFactory, context.batchSize(),
            limit == FormatReader.NO_LIMIT || limit < 0 ? -1 : limit);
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

    /**
     * The columns to emit, in the planned types. Only a column the plan doesn't know (no plan at all) takes its type
     * from this output; one the output lacks is emitted all null.
     */
    static List<Attribute> columns(List<Attribute> planned, List<String> projected, WorkflowOutput.Table table) {
        Map<String, DataType> types = new HashMap<>();
        table.columns().forEach(c -> types.put(c.name(), c.type()));
        if (planned != null) {
            planned.forEach(a -> types.put(a.name(), a.dataType()));
        }
        List<String> names = projected != null ? projected
            : planned != null ? planned.stream().map(Attribute::name).toList()
            : table.columns().stream().map(WorkflowOutput.Column::name).toList();
        List<Attribute> attributes = new ArrayList<>(names.size());
        for (String name : names) {
            attributes.add(attribute(name, types.getOrDefault(name, DataType.KEYWORD)));
        }
        return attributes;
    }

    private WorkflowOutput.Table table(StorageObject object) throws IOException {
        String json;
        try (InputStream in = object.newStream()) {
            json = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
        try {
            return WorkflowOutput.toTable(Json.parse(json), path);
        } catch (IllegalArgumentException | IllegalStateException e) {
            throw CompatErrors.failed(object.path(), 0, e.getMessage());
        }
    }

    private static Attribute attribute(String name, DataType type) {
        return new ReferenceAttribute(Source.EMPTY, null, name, type, Nullability.TRUE, null, false);
    }

    @Override
    public FormatReader withSchema(List<Attribute> schema) {
        return new WorkflowFormatReader(blockFactory, path, schema);
    }

    @Override
    public String formatName() {
        return FORMAT;
    }

    @Override
    public List<String> fileExtensions() {
        return List.of();
    }

    @Override
    public Configured<FormatReader> withConfigTrackingConsumedKeys(Map<String, Object> config) {
        String p = Objects.toString(WorkflowConfig.effective(config).get("path"), null);
        return Configured.fromKnownSubset(new WorkflowFormatReader(blockFactory, p == null || p.isBlank() ? null : p, schema), config,
            WorkflowConfig.READER_KEYS);
    }

    @Override
    public RowPositionStrategy rowPositionStrategy() {
        return PassThroughRowPositionStrategy.INSTANCE;
    }

    @Override
    public void close() {}
}
