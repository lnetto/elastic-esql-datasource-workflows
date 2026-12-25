/*
 * Kibana Workflows connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.workflow;

import org.elasticsearch.common.logging.LogConfigurator;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

/** What the querying user's key is asked for: how long it lives, and what it may do. */
class UserKeyTests {

    static {
        // UserKey logs; outside an Elasticsearch node, logging needs setting up first
        LogConfigurator.configureESLogging();
    }

    @Test
    void theKeyExpiresAMinuteAfterTheRunsTimeout() {
        Map<?, ?> body = (Map<?, ?>) Json.parse(UserKey.requestBody(Duration.ofSeconds(300), null));
        assertEquals("360s", body.get("expiration"));
        assertEquals("esql-datasource-workflow", body.get("name"));
        assertEquals("3660s", ((Map<?, ?>) Json.parse(UserKey.requestBody(Duration.ofSeconds(3600), null))).get("expiration"));
    }

    @Test
    void withoutRoleDescriptorsNoneAreSentSoTheKeyHasTheUsersPrivileges() {
        assertFalse(((Map<?, ?>) Json.parse(UserKey.requestBody(Duration.ofSeconds(5), null))).containsKey("role_descriptors"));
        assertFalse(((Map<?, ?>) Json.parse(UserKey.requestBody(Duration.ofSeconds(5), Map.of()))).containsKey("role_descriptors"));
    }

    @Test
    void theDataSourcesRoleDescriptorsAreSentAsTheyAre() {
        Map<String, Object> descriptors = WorkflowConfig.roleDescriptors("""
            {"run-workflows": {
              "indices": [{"names": ["logs-*"], "privileges": ["read"]}],
              "applications": [{"application": "kibana-.kibana", "privileges": ["feature_workflowsManagement.workflow_execute"],
                                "resources": ["*"]}]}}""");
        Map<?, ?> body = (Map<?, ?>) Json.parse(UserKey.requestBody(Duration.ofSeconds(5), descriptors));
        assertEquals(descriptors, body.get("role_descriptors"));
        Map<?, ?> role = (Map<?, ?>) ((Map<?, ?>) body.get("role_descriptors")).get("run-workflows");
        assertEquals(List.of(Map.of("names", List.of("logs-*"), "privileges", List.of("read"))), role.get("indices"));
        assertEquals("65s", body.get("expiration"));
    }
}
