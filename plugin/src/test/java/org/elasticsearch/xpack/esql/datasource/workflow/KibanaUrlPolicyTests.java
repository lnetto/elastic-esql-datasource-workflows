/*
 * Kibana Workflows connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.workflow;

import org.elasticsearch.common.logging.LogConfigurator;
import org.elasticsearch.common.settings.Settings;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Which Kibana URLs the cluster's settings allow a data source to name. */
class KibanaUrlPolicyTests {

    static {
        // Elasticsearch's settings log; outside a node, logging needs setting up first
        LogConfigurator.configureESLogging();
    }

    @AfterEach
    void defaults() {
        WorkflowNode.allowedKibanaHosts(List.of());
        WorkflowNode.allowInsecureHttp(false);
    }

    private static boolean allowed(KibanaUrlPolicy policy, String url) {
        try {
            policy.check(WorkflowConfig.kibanaUrl(url));
            return true;
        } catch (IllegalArgumentException e) {
            return false;
        }
    }

    @Test
    void byDefaultAnyHostButOnlyOverHttps() {
        KibanaUrlPolicy policy = KibanaUrlPolicy.DEFAULT;
        assertTrue(allowed(policy, "https://my-deployment.kb.us-east-1.aws.elastic-cloud.com"));
        assertTrue(allowed(policy, "https://10.0.0.5:5601/kibana"));
        String message = assertThrows(IllegalArgumentException.class, () -> policy.check(URI.create("http://kibana:5601"))).getMessage();
        assertTrue(message.contains("[kibana_url] must be https"), message);
        assertTrue(message.contains("[esql.datasource.workflows.allow_insecure_http]"), message);
        assertFalse(allowed(policy, "HTTP://kibana:5601"));

        KibanaUrlPolicy insecure = KibanaUrlPolicy.of(List.of(), true);
        assertTrue(allowed(insecure, "http://kibana:5601"));
        assertTrue(allowed(insecure, "https://kibana:5601"));
    }

    @Test
    void aNonEmptyListAllowsOnlyTheHostsItNames() {
        KibanaUrlPolicy policy = KibanaUrlPolicy.of(List.of("kb.example.com", "*.kb.elastic-cloud.com", "kibana.internal:5601",
            "*.svc.local:5601", "[::1]:5601", "10.0.0.5"), true);
        for (String url : List.of(
            "https://kb.example.com",
            "https://KB.Example.com/kibana",
            "https://kb.example.com:8443",                 // a pattern with no port: any port
            "http://kb.example.com",
            "https://my-deployment.kb.elastic-cloud.com",
            "https://a.b.kb.elastic-cloud.com",
            "https://kibana.internal:5601",
            "http://kibana.internal:5601",
            "https://x.svc.local:5601",
            "https://[::1]:5601",
            "https://10.0.0.5:5601"
        )) {
            assertTrue(allowed(policy, url), url);
        }
        for (String url : List.of(
            "https://attacker.example.com",
            "https://example.com",
            "https://kb.example.com.attacker.net",
            "https://notkb.example.com",
            "https://kb.elastic-cloud.com",                // a wildcard is for hosts under the suffix, not the suffix
            "https://evilkb.elastic-cloud.com",
            "https://kb.elastic-cloud.com.attacker.net",
            "https://kibana.internal",                     // port 443, not 5601
            "https://kibana.internal:9200",
            "https://x.svc.local",
            "https://[::1]:9200",
            "https://[::2]:5601",
            "https://10.0.0.50"
        )) {
            assertFalse(allowed(policy, url), url);
        }
        String message = assertThrows(IllegalArgumentException.class, () -> policy.check(URI.create("https://attacker.example.com:8443")))
            .getMessage();
        assertTrue(message.contains("host [attacker.example.com:8443]"), message);
        assertTrue(message.contains("[esql.datasource.workflows.allowed_kibana_hosts]"), message);
        // the default ports count as named
        KibanaUrlPolicy ports = KibanaUrlPolicy.of(List.of("a.example.com:443", "b.example.com:80"), true);
        assertTrue(allowed(ports, "https://a.example.com"));
        assertFalse(allowed(ports, "http://a.example.com"));
        assertTrue(allowed(ports, "http://b.example.com"));
        assertFalse(allowed(ports, "https://b.example.com"));
        // http is refused first, whatever the list says
        assertFalse(allowed(KibanaUrlPolicy.of(List.of("kb.example.com"), false), "http://kb.example.com"));
    }

    @Test
    void aPatternThatIsNotAHostIsRefused() {
        for (String pattern : List.of("", " ", "*", "*.", "*.*.example.com", "kb.*.example.com", "https://kb.example.com",
            "kb.example.com/kibana", "kb.example.com:", "kb.example.com:0", "kb.example.com:70000", "kb.example.com:https",
            "user@kb.example.com", "::1", "[::1", "*.[::1]", ".example.com", "kb example.com")) {
            assertThrows(IllegalArgumentException.class, () -> KibanaUrlPolicy.HostPattern.parse(pattern), pattern);
            // and so is setting it
            Settings settings = Settings.builder().putList(KibanaUrlPolicy.ALLOWED_HOSTS_SETTING, "kb.example.com", pattern).build();
            assertThrows(IllegalArgumentException.class, () -> WorkflowDataSourcePlugin.ALLOWED_KIBANA_HOSTS.get(settings), pattern);
        }
        assertDoesNotThrow(() -> KibanaUrlPolicy.HostPattern.parse(" KB.Example.com:5601 "));
    }

    @Test
    void bothAreDynamicNodeSettingsThePluginRegisters() {
        try (WorkflowDataSourcePlugin plugin = new WorkflowDataSourcePlugin()) {
            assertEquals(List.of(WorkflowDataSourcePlugin.ALLOWED_KIBANA_HOSTS, WorkflowDataSourcePlugin.ALLOW_INSECURE_HTTP),
                plugin.getSettings());
        } catch (java.io.IOException e) {
            throw new AssertionError(e);
        }
        assertEquals("esql.datasource.workflows.allowed_kibana_hosts", WorkflowDataSourcePlugin.ALLOWED_KIBANA_HOSTS.getKey());
        assertEquals("esql.datasource.workflows.allow_insecure_http", WorkflowDataSourcePlugin.ALLOW_INSECURE_HTTP.getKey());
        for (var setting : List.of(WorkflowDataSourcePlugin.ALLOWED_KIBANA_HOSTS, WorkflowDataSourcePlugin.ALLOW_INSECURE_HTTP)) {
            assertTrue(setting.isDynamic(), setting.getKey());
            assertTrue(setting.hasNodeScope(), setting.getKey());
        }
        assertEquals(List.of(), WorkflowDataSourcePlugin.ALLOWED_KIBANA_HOSTS.get(Settings.EMPTY));
        assertEquals(false, WorkflowDataSourcePlugin.ALLOW_INSECURE_HTTP.get(Settings.EMPTY));
        assertEquals(List.of("kb.example.com", "*.kb.example.com:9243"), WorkflowDataSourcePlugin.ALLOWED_KIBANA_HOSTS.get(
            Settings.builder().putList(KibanaUrlPolicy.ALLOWED_HOSTS_SETTING, "kb.example.com", "*.kb.example.com:9243").build()));
    }

    @Test
    void aDataSourceIsRefusedWhenItIsCreated() {
        // http, with the settings as they come
        List<String> errors = WorkflowDataSourceValidator.dataSourceErrors(Map.of("kibana_url", "http://kibana:5601"));
        assertEquals(1, errors.size(), errors.toString());
        assertTrue(errors.get(0).contains("[esql.datasource.workflows.allow_insecure_http]"), errors.toString());
        assertEquals(List.of(), WorkflowDataSourceValidator.dataSourceErrors(Map.of("kibana_url", "https://kibana:5601")));

        WorkflowNode.allowInsecureHttp(true);
        assertEquals(List.of(), WorkflowDataSourceValidator.dataSourceErrors(Map.of("kibana_url", "http://kibana:5601")));

        // a host the list doesn't name
        WorkflowNode.allowedKibanaHosts(List.of("kibana", "*.kb.example.com"));
        assertEquals(List.of(), WorkflowDataSourceValidator.dataSourceErrors(Map.of("kibana_url", "http://kibana:5601")));
        assertEquals(List.of(), WorkflowDataSourceValidator.dataSourceErrors(Map.of("kibana_url", "https://a.kb.example.com")));
        errors = WorkflowDataSourceValidator.dataSourceErrors(Map.of("kibana_url", "https://attacker.example.com"));
        assertEquals(1, errors.size(), errors.toString());
        assertTrue(errors.get(0).contains("[esql.datasource.workflows.allowed_kibana_hosts]"), errors.toString());

        // the list emptied again: any host
        WorkflowNode.allowedKibanaHosts(List.of());
        assertEquals(List.of(), WorkflowDataSourceValidator.dataSourceErrors(Map.of("kibana_url", "https://attacker.example.com")));
    }
}
