/*
 * Kibana Workflows connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.workflow;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** A dataset's effective settings: the connection is the data source's, whatever a dataset says. */
class WorkflowConfigTests {

    private static final Map<String, Object> DATA_SOURCE = Map.of("kibana_url", "https://kb.example.com");

    @Test
    void underTheDataSourcesEnvelopeADatasetsConnectionSettingsAreIgnored() {
        WorkflowConfig c = WorkflowConfig.parse("workflow://wf", Map.of(
            WorkflowConfig.DATASOURCE_ENVELOPE_KEY, DATA_SOURCE,
            "kibana_url", "https://attacker.example.com",
            "verify_tls", false,
            "ca_cert", "-----BEGIN CERTIFICATE-----",
            "space", "other",
            "path", "rows",
            "step", "out",
            "timeout", 5
        ));
        assertEquals("https://kb.example.com", c.kibanaUrl().toString());
        assertTrue(c.verifyTls());
        assertNull(c.caCert());
        assertEquals("default", c.space());
        // what a dataset may set still wins
        assertEquals("rows", c.path());
        assertEquals("out", c.step());
        assertEquals(Duration.ofSeconds(5), c.timeout());
    }

    @Test
    void aStoredTimeoutOverTheLimitIsCapped() {
        WorkflowConfig c = WorkflowConfig.parse("workflow://wf", Map.of("kibana_url", "https://kb.example.com", "timeout", 999999));
        assertEquals(Duration.ofSeconds(3600), c.timeout());
        assertEquals(Duration.ofSeconds(300), WorkflowConfig.parse("workflow://wf", DATA_SOURCE).timeout());
    }

    @Test
    void theConnectionMustBeThatOfAWorkflowDataSource() {
        // Elasticsearch hands the storage provider one flat map, dataset settings over the data source's
        WorkflowConfig ok = WorkflowConfig.parse("workflow://wf", Map.of("kibana_url", "https://kb.example.com/", "path", "rows"));
        ok.requireDataSource(List.of(Map.of("kibana_url", "https://other.example.com"), DATA_SOURCE));

        WorkflowConfig redirected = WorkflowConfig.parse("workflow://wf", Map.of("kibana_url", "https://attacker.example.com"));
        String message = assertThrows(IllegalArgumentException.class, () -> redirected.requireDataSource(List.of(DATA_SOURCE)))
            .getMessage();
        assertTrue(message.contains("can only be set on the data source"), message);

        for (Map<String, Object> override : List.<Map<String, Object>>of(
            Map.of("verify_tls", false),
            Map.of("ca_cert", "-----BEGIN CERTIFICATE-----"),
            Map.of("space", "other")
        )) {
            Map<String, Object> flat = new java.util.HashMap<>(DATA_SOURCE);
            flat.putAll(override);
            WorkflowConfig c = WorkflowConfig.parse("workflow://wf", flat);
            assertThrows(IllegalArgumentException.class, () -> c.requireDataSource(List.of(DATA_SOURCE)), override.toString());
            // the same settings on the data source itself are the admin's to choose
            c.requireDataSource(List.of(flat));
        }
        assertThrows(IllegalArgumentException.class, () -> ok.requireDataSource(List.of()));
        // a data source with no usable kibana_url is nobody's connection
        assertThrows(IllegalArgumentException.class, () -> ok.requireDataSource(List.of(Map.of("space", "default"))));
    }

    @Test
    void kibanaUrlIsABaseUrlAndNothingElse() {
        assertEquals("https://kb.example.com", WorkflowConfig.kibanaUrl("https://kb.example.com/").toString());
        assertEquals("http://kibana:5601/kibana", WorkflowConfig.kibanaUrl("http://kibana:5601/kibana/").toString());
        assertEquals("https://[::1]:5601", WorkflowConfig.kibanaUrl("https://[::1]:5601").toString());
        for (String url : List.of(
            "http://10.0.0.5:9200/_search?x=",
            "https://kb.example.com?",
            "https://kb.example.com/#",
            "https://kb.example.com/kibana#frag",
            "https://user:password@kb.example.com",
            "https://kb.example.com@attacker.example.com/",
            "ftp://kb.example.com",
            "kb.example.com",
            "https:///nohost",
            "https://kb.example.com/a b"
        )) {
            assertThrows(IllegalArgumentException.class, () -> WorkflowConfig.kibanaUrl(url), url);
            assertThrows(IllegalArgumentException.class, () -> WorkflowConfig.parse("workflow://wf", Map.of("kibana_url", url)), url);
            // refused when the data source is created, not only when it is first used
            assertEquals(1, WorkflowDataSourceValidator.dataSourceErrors(Map.of("kibana_url", url)).size(), url);
        }
    }
}
