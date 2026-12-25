/*
 * Kibana Workflows connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.workflow;

import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.reflect.Method;

/**
 * Whether the ES|QL query that the current thread is reading for has been cancelled.
 *
 * <p>The datasource SPI hands a storage provider no cancellation signal: nothing in {@code StorageProvider},
 * {@code StorageObject} or {@code FormatReadContext} carries the task. Elasticsearch does keep one for its own storage
 * code, though: every thread it reads external data on (planning and execution) runs inside
 * {@code StorageRetryCancellation.runWithCancellation(task::isCancelled, ...)}, and
 * {@code StorageRetryCancellation.isCancelled()} answers for the current thread. That class is not part of the SPI
 * (package-private before Elasticsearch 9.6.0, public from it), so it is reached by reflection, on every version the
 * same way; where it can't be, a query is never seen as cancelled and a run is waited for until its timeout, as before.
 * Must be asked on the thread Elasticsearch called the storage object on.
 */
final class QueryCancellation {

    private static final Logger LOGGER = LogManager.getLogger(QueryCancellation.class);

    static final String SIGNAL_CLASS = "org.elasticsearch.xpack.esql.datasources.StorageRetryCancellation";

    private static final MethodHandle IS_CANCELLED = find();

    private QueryCancellation() {}

    private static MethodHandle find() {
        try {
            Class<?> signal = Class.forName(SIGNAL_CLASS, true, StorageProvider.class.getClassLoader());
            Method isCancelled = signal.getDeclaredMethod("isCancelled");
            isCancelled.setAccessible(true);
            return MethodHandles.lookup().unreflect(isCancelled);
        } catch (ReflectiveOperationException | RuntimeException | LinkageError e) {
            LOGGER.warn("this Elasticsearch has no [" + SIGNAL_CLASS + ".isCancelled()]: a cancelled ES|QL query waits for its workflow "
                + "run until the dataset's [timeout]", e);
            return null;
        }
    }

    /** False where Elasticsearch's signal couldn't be found: then {@link #isCancelled} only sees a thread's interrupt. */
    static boolean available() {
        return IS_CANCELLED != null;
    }

    /** True once the current thread's query is cancelled, or the thread is interrupted (the node is stopping). */
    static boolean isCancelled() {
        if (Thread.currentThread().isInterrupted()) {
            return true;
        }
        if (IS_CANCELLED == null) {
            return false;
        }
        try {
            return (boolean) IS_CANCELLED.invoke();
        } catch (Throwable e) {
            return false;
        }
    }
}
