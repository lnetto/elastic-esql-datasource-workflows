/*
 * Kibana Workflows connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.workflow;

import org.elasticsearch.common.logging.LogConfigurator;
import org.elasticsearch.core.CheckedRunnable;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Method;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * The cancellation signal is Elasticsearch's own, outside the SPI: this fails the build for an Elasticsearch version
 * where it is no longer there, or no longer says what it did.
 */
class QueryCancellationTests {

    static {
        LogConfigurator.configureESLogging();
    }

    /** Runs {@code body} as Elasticsearch runs a read of external data for a query whose task says {@code cancelled}. */
    private static void asAQuery(BooleanSupplier cancelled, CheckedRunnable<Exception> body) throws Exception {
        Method scope = Class.forName(QueryCancellation.SIGNAL_CLASS).getDeclaredMethod("runWithCancellation", BooleanSupplier.class,
            CheckedRunnable.class);
        scope.setAccessible(true);
        scope.invoke(null, cancelled, body);
    }

    @Test
    void thisElasticsearchHasTheSignal() {
        assertTrue(QueryCancellation.available());
    }

    @Test
    void aReadSeesItsOwnQuerysCancellation() throws Exception {
        assertFalse(QueryCancellation.isCancelled(), "no query on this thread");
        AtomicBoolean cancelled = new AtomicBoolean();
        asAQuery(cancelled::get, () -> {
            assertFalse(QueryCancellation.isCancelled());
            cancelled.set(true);
            assertTrue(QueryCancellation.isCancelled());
        });
        assertFalse(QueryCancellation.isCancelled(), "the query's read is over");
    }

    @Test
    void anInterruptedThreadCountsAsCancelled() {
        Thread.currentThread().interrupt();
        try {
            assertTrue(QueryCancellation.isCancelled());
        } finally {
            Thread.interrupted();
        }
    }
}
