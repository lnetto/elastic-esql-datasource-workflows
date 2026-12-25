/*
 * Kibana Workflows connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.workflow;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** What a data source and a dataset may set: where Kibana is and how far to trust it is the data source's alone. */
class WorkflowDataSourceValidatorTests {

    private static final Map<String, Object> DATA_SOURCE = Map.of("kibana_url", "https://kb.example.com");

    private static List<String> dataset(Map<String, Object> datasetSettings) {
        return WorkflowDataSourceValidator.datasetErrors(DATA_SOURCE, "workflow://wf", datasetSettings);
    }

    private static void assertRefused(String because, List<String> errors) {
        assertTrue(errors.stream().anyMatch(e -> e.contains(because)), "wanted [" + because + "] in " + errors);
    }

    @Test
    void theReadmesAndTheE2eDatasetsAreAccepted() {
        assertEquals(List.of(), WorkflowDataSourceValidator.dataSourceErrors(DATA_SOURCE));
        for (Map<String, Object> settings : List.<Map<String, Object>>of(
            Map.of(),
            Map.of("path", "ips"),
            Map.of("path", "lines", "inputs", Map.of("url", "https://check.torproject.org/torbulkexitlist")),
            Map.of("inputs", Map.of("greeting", "hello from e2e")),
            Map.of("step", "nope"),
            Map.of("timeout", 3),
            Map.of("format", "workflow")
        )) {
            assertEquals(List.of(), dataset(settings), settings.toString());
        }
    }

    @Test
    void aDatasetCannotSayWhereKibanaIsOrHowFarToTrustIt() {
        for (Map<String, Object> settings : List.<Map<String, Object>>of(
            Map.of("kibana_url", "https://attacker.example.com"),
            Map.of("verify_tls", false),
            Map.of("ca_cert", "-----BEGIN CERTIFICATE-----"),
            Map.of("space", "other")
        )) {
            assertRefused("[" + settings.keySet().iterator().next() + "] can only be set on the data source", dataset(settings));
            // on the data source they are the administrator's to choose
            Map<String, Object> dataSource = new HashMap<>(DATA_SOURCE);
            dataSource.putAll(settings);
            assertEquals(List.of(), WorkflowDataSourceValidator.dataSourceErrors(dataSource));
            assertEquals(List.of(), WorkflowDataSourceValidator.datasetErrors(dataSource, "workflow://wf", Map.of("path", "rows")));
        }
    }

    @Test
    void timeoutHasAnUpperBoundOnTheDatasetAndOnTheDataSource() {
        assertEquals(List.of(), dataset(Map.of("timeout", 3600)));
        assertRefused("[timeout] must be at most 3600", dataset(Map.of("timeout", 3601)));
        assertRefused("[timeout] must be at most 3600", dataset(Map.of("timeout", "86400")));

        assertEquals(List.of(), WorkflowDataSourceValidator.dataSourceErrors(Map.of("kibana_url", "https://kb.example.com", "timeout", 3600)));
        assertRefused("[timeout] must be at most 3600",
            WorkflowDataSourceValidator.dataSourceErrors(Map.of("kibana_url", "https://kb.example.com", "timeout", 999999)));
    }

    @Test
    void unknownSettingsAreRefused() {
        assertRefused("unknown dataset setting [colour]", dataset(Map.of("colour", "red")));
        assertRefused("unknown setting [colour]", WorkflowDataSourceValidator.dataSourceErrors(Map.of("colour", "red")));
    }
}
