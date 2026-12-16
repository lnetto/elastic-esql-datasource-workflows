/*
 * Kibana Workflows connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.workflow;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.logging.LogConfigurator;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Rows come out in the planned columns and types, whatever the output holds. */
class WorkflowFormatReaderTests {

    static {
        // BlockFactory logs; outside an Elasticsearch node, logging needs setting up first
        LogConfigurator.configureESLogging();
    }

    private static final BlockFactory BLOCKS = new BlockFactory(new NoopCircuitBreaker("test"), BigArrays.NON_RECYCLING_INSTANCE);

    private static Attribute attr(String name, DataType type) {
        return new ReferenceAttribute(Source.EMPTY, null, name, type, Nullability.TRUE, null, false);
    }

    @Test
    void plannedTypesWinAndMissingColumnsAreNull() {
        // planned: n long, gone keyword; this output has n as text and no "gone"
        WorkflowOutput.Table table = WorkflowOutput.toTable(Json.parse("[{\"n\":\"seven\"},{\"n\":8}]"), null);
        List<Attribute> planned = List.of(attr("n", DataType.LONG), attr("gone", DataType.KEYWORD));
        List<Attribute> cols = WorkflowFormatReader.columns(planned, null, table);
        assertEquals(List.of(DataType.LONG, DataType.KEYWORD), cols.stream().map(Attribute::dataType).toList());

        WorkflowResultCursor cursor = new WorkflowResultCursor(table.rows(), cols, BLOCKS, 100, -1);
        Page page = cursor.next();
        try {
            LongBlock n = page.getBlock(0);
            assertTrue(n.isNull(0));             // "seven" isn't a long
            assertEquals(8L, n.getLong(n.getFirstValueIndex(1)));
            BytesRefBlock gone = page.getBlock(1);
            assertTrue(gone.isNull(0));
            assertTrue(gone.isNull(1));
        } finally {
            page.releaseBlocks();
        }
        assertFalse(cursor.hasNext());
    }

    @Test
    void projectionKeepsPlannedTypes() {
        WorkflowOutput.Table table = WorkflowOutput.toTable(Json.parse("[{\"a\":1,\"b\":true}]"), null);
        List<Attribute> planned = List.of(attr("a", DataType.KEYWORD), attr("b", DataType.BOOLEAN));
        List<Attribute> cols = WorkflowFormatReader.columns(planned, List.of("a"), table);
        assertEquals(List.of("a"), cols.stream().map(Attribute::name).toList());
        assertEquals(DataType.KEYWORD, cols.get(0).dataType());
        Page page = new WorkflowResultCursor(table.rows(), cols, BLOCKS, 100, -1).next();
        try {
            BytesRefBlock a = page.getBlock(0);
            assertEquals("1", a.getBytesRef(a.getFirstValueIndex(0), new BytesRef()).utf8ToString());
        } finally {
            page.releaseBlocks();
        }
    }

    @Test
    void noRowsIsNoPages() {
        WorkflowOutput.Table table = WorkflowOutput.toTable(Map.of("rows", List.of()), "rows");
        assertEquals(0, table.rows().size());
        List<Attribute> cols = WorkflowFormatReader.columns(List.of(attr("x", DataType.LONG)), null, table);
        assertFalse(new WorkflowResultCursor(table.rows(), cols, BLOCKS, 100, -1).hasNext());
    }

    @Test
    void withoutAPlanTheOutputsOwnColumns() {
        WorkflowOutput.Table table = WorkflowOutput.toTable(Json.parse("[{\"a\":1,\"b\":\"x\"}]"), null);
        List<Attribute> cols = WorkflowFormatReader.columns(null, null, table);
        assertEquals(List.of("a", "b"), cols.stream().map(Attribute::name).toList());
        assertEquals(List.of(DataType.LONG, DataType.KEYWORD), cols.stream().map(Attribute::dataType).toList());
    }
}
