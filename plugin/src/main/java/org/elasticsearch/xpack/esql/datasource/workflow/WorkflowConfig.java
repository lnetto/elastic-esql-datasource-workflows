/*
 * Kibana Workflows connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.workflow;

import java.net.URI;
import java.time.Duration;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/**
 * A dataset's settings: which Kibana, which workflow, its inputs, and where in its output the rows are.
 *
 * <pre>
 *   resource    workflow://my-workflow          the workflow's name or id
 *   kibana_url  https://my-deployment.kb.us-east-1.aws.elastic-cloud.com   (the data source's, never a dataset's)
 *   inputs      {"index": "logs-*"}             the workflow's inputs (fixed per dataset)
 *   step        list_alerts                     whose output becomes rows (default: the last step with output)
 *   path        hits.hits                       where in that output the rows are (default: found automatically)
 *   key_role_descriptors  {"run": {...}}        limits the querying user's key (the data source's, never a dataset's)
 * </pre>
 */
record WorkflowConfig(
    String location,
    String workflow,
    URI kibanaUrl,
    String space,
    Map<String, Object> inputs,
    String step,
    String path,
    boolean verifyTls,
    String caCert,
    Duration timeout,
    Map<String, Object> keyRoleDescriptors
) {

    static final String TYPE = "workflow";
    static final String SCHEME = "workflow";
    static final String DATASOURCE_ENVELOPE_KEY = "_datasource";
    static final String LOCATION_KEY = "location";

    static final Set<String> CONFIG_KEYS = Set.copyOf(new LinkedHashSet<>(java.util.List.of(
        "kibana_url", "space", "inputs", "step", "path", "verify_tls", "ca_cert", "timeout", "key_role_descriptors"
    )));

    /**
     * Role descriptors the querying user's key is made with, as Elasticsearch's create API key API takes them: the key
     * can then do only what both the user and these descriptors allow. Unset, the key can do all the user can.
     */
    static final String KEY_ROLE_DESCRIPTORS = "key_role_descriptors";

    /**
     * Where Kibana is, how far to trust it, and what the key sent to it may do. Each query sends Kibana a key with the
     * querying user's privileges, so these are for whoever may create data sources (a cluster privilege) to say, never
     * for a dataset.
     */
    static final Set<String> DATASOURCE_ONLY_KEYS = Set.of("kibana_url", "space", "verify_tls", "ca_cert", KEY_ROLE_DESCRIPTORS);
    static final Set<String> DATASET_KEYS = CONFIG_KEYS.stream().filter(k -> DATASOURCE_ONLY_KEYS.contains(k) == false)
        .collect(java.util.stream.Collectors.toUnmodifiableSet());

    /** The longest a run is waited for, and so (plus a minute) the longest the querying user's key can live. */
    static final long MAX_TIMEOUT_SECONDS = 3600;

    /** Where the rows are in the output: the format reader's setting. Every other setting shapes the run. */
    static final Set<String> READER_KEYS = Set.of("path");
    static final Set<String> RUN_KEYS = CONFIG_KEYS.stream().filter(k -> READER_KEYS.contains(k) == false)
        .collect(java.util.stream.Collectors.toUnmodifiableSet());

    static boolean handles(String location) {
        return location != null && location.startsWith(SCHEME + "://") && location.length() > (SCHEME + "://").length();
    }

    /**
     * Keys Elasticsearch adds to every dataset's config itself, without the leading underscore its other framework
     * keys have: 9.6.0 fills in {@code schema_resolution} (a file-format option) for datasets that don't set it.
     * Never this plugin's to read, and never reported as unknown.
     */
    static final Set<String> FRAMEWORK_KEYS = Set.of("schema_resolution");

    /**
     * The _datasource envelope flattened underneath dataset-level keys (which win, except for
     * {@link #DATASOURCE_ONLY_KEYS}: under an envelope those are the data source's alone); _-keys and framework keys
     * dropped. A map with no envelope is taken as already flattened: that is how Elasticsearch hands a dataset's
     * settings to the storage provider, which is why {@link #requireDataSource} exists.
     */
    static Map<String, Object> effective(Map<String, Object> config) {
        if (config == null || config.isEmpty()) {
            return Map.of();
        }
        Map<String, Object> out = new HashMap<>();
        boolean envelope = false;
        if (config.get(DATASOURCE_ENVELOPE_KEY) instanceof Map<?, ?> ds) {
            envelope = true;
            for (Map.Entry<?, ?> e : ds.entrySet()) {
                out.put(String.valueOf(e.getKey()), e.getValue());
            }
        }
        for (Map.Entry<String, Object> e : config.entrySet()) {
            if (e.getKey().startsWith("_") == false && FRAMEWORK_KEYS.contains(e.getKey()) == false
                && (envelope && DATASOURCE_ONLY_KEYS.contains(e.getKey())) == false) {
                out.put(e.getKey(), e.getValue());
            }
        }
        return out;
    }

    static WorkflowConfig parse(String location, Map<String, Object> rawConfig) {
        Map<String, Object> config = effective(rawConfig);
        if (location == null) {
            location = str(config, LOCATION_KEY, null);
        }
        if (handles(location) == false) {
            throw new IllegalArgumentException("workflow dataset resource must be workflow://<workflow name or id>, got [" + location + "]");
        }
        // names may hold spaces and other characters a URI host can't, so take the text as is
        String workflow = java.net.URLDecoder.decode(location.substring((SCHEME + "://").length()), java.nio.charset.StandardCharsets.UTF_8);
        if (workflow.endsWith("/")) {
            workflow = workflow.substring(0, workflow.length() - 1);
        }
        URI kibana = kibanaUrl(str(config, "kibana_url", null));
        Map<String, Object> inputs = new HashMap<>();
        Object in = config.get("inputs");
        if (in instanceof Map<?, ?> m) {
            m.forEach((k, v) -> inputs.put(String.valueOf(k), v));
        } else if (in instanceof String s && s.isBlank() == false) {
            if (Json.parse(s) instanceof Map<?, ?> m) {
                m.forEach((k, v) -> inputs.put(String.valueOf(k), v));
            } else {
                throw new IllegalArgumentException("[inputs] must be an object, got [" + s + "]");
            }
        } else if (in != null) {
            throw new IllegalArgumentException("[inputs] must be an object, got [" + in + "]");
        }
        long timeout = lng(config, "timeout", 300);
        return new WorkflowConfig(
            location,
            workflow,
            kibana,
            str(config, "space", "default"),
            Map.copyOf(inputs),
            str(config, "step", null),
            str(config, "path", null),
            bool(config, "verify_tls", true),
            str(config, "ca_cert", null),
            // capped here too: a dataset or data source stored before the limit existed may hold more
            Duration.ofSeconds(Math.min(MAX_TIMEOUT_SECONDS, Math.max(1, timeout))),
            roleDescriptors(config.get(KEY_ROLE_DESCRIPTORS))
        );
    }

    /** What Elasticsearch's API takes in one role descriptor; anything else is a typo better found now than per query. */
    private static final Set<String> ROLE_DESCRIPTOR_FIELDS = Set.of("cluster", "indices", "applications", "run_as", "global",
        "metadata", "transient_metadata", "description", "remote_indices", "remote_cluster", "restriction");

    /**
     * [key_role_descriptors] as an object of role name to role descriptor, or null when unset. Given as a JSON object
     * or as a string holding one. Its shape is checked here, when the data source is created; whether the privileges
     * it names exist is for Elasticsearch to say when a key is made. An empty object is refused: to Elasticsearch it
     * means "everything the user can do", the opposite of what setting it suggests.
     */
    static Map<String, Object> roleDescriptors(Object value) {
        if (value == null || (value instanceof String s && s.isBlank())) {
            return null;
        }
        Object parsed;
        try {
            // through JSON either way, so the same descriptors compare equal however they were given or stored
            parsed = Json.parse(value instanceof String s ? s : Json.write(value));
        } catch (IllegalArgumentException | IllegalStateException e) {
            throw new IllegalArgumentException("[" + KEY_ROLE_DESCRIPTORS + "] must be a JSON object of role descriptors: "
                + e.getMessage());
        }
        if (parsed instanceof Map<?, ?> == false) {
            throw new IllegalArgumentException("[" + KEY_ROLE_DESCRIPTORS + "] must be a JSON object of role descriptors, such as "
                + "{\"run-workflows\": {\"indices\": [...], \"applications\": [...]}}");
        }
        // sorted: the same descriptors always read, write and hash the same
        Map<String, Object> roles = new java.util.TreeMap<>();
        ((Map<?, ?>) parsed).forEach((k, v) -> roles.put(String.valueOf(k), v));
        if (roles.isEmpty()) {
            throw new IllegalArgumentException("[" + KEY_ROLE_DESCRIPTORS + "] is empty, which limits nothing: name at least one role "
                + "descriptor, or leave the setting out");
        }
        for (Map.Entry<String, Object> role : roles.entrySet()) {
            String where = "[" + KEY_ROLE_DESCRIPTORS + "] role [" + role.getKey() + "]";
            if (role.getValue() instanceof Map<?, ?> == false) {
                throw new IllegalArgumentException(where + " must be an object (a role descriptor), got [" + role.getValue() + "]");
            }
            for (Map.Entry<?, ?> field : ((Map<?, ?>) role.getValue()).entrySet()) {
                String name = String.valueOf(field.getKey());
                if (ROLE_DESCRIPTOR_FIELDS.contains(name) == false) {
                    throw new IllegalArgumentException(where + " has an unknown field [" + name + "]; a role descriptor has "
                        + ROLE_DESCRIPTOR_FIELDS.stream().sorted().toList());
                }
                boolean list = field.getValue() instanceof java.util.List<?>;
                if (Set.of("cluster", "run_as").contains(name) && (list == false
                    || ((java.util.List<?>) field.getValue()).stream().allMatch(String.class::isInstance) == false)) {
                    throw new IllegalArgumentException(where + ": [" + name + "] must be a list of strings");
                }
                if (Set.of("indices", "applications", "remote_indices", "remote_cluster").contains(name) && (list == false
                    || ((java.util.List<?>) field.getValue()).stream().allMatch(Map.class::isInstance) == false)) {
                    throw new IllegalArgumentException(where + ": [" + name + "] must be a list of objects");
                }
            }
        }
        return java.util.Collections.unmodifiableMap(roles);
    }

    static URI kibanaUrl(String url) {
        if (url == null) {
            throw new IllegalArgumentException("[kibana_url] is required, e.g. https://my-deployment.kb.us-east-1.aws.elastic-cloud.com");
        }
        URI kibana;
        try {
            kibana = URI.create(url.replaceFirst("/+$", ""));
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("[kibana_url] must be an http(s) URL, got [" + url + "]");
        }
        if (kibana.getScheme() == null || kibana.getHost() == null || (kibana.getScheme().equals("http") == false
            && kibana.getScheme().equals("https") == false)) {
            throw new IllegalArgumentException("[kibana_url] must be an http(s) URL, got [" + url + "]");
        }
        // a base URL only: the API's path is added to it, and anything after a ? or # would swallow that path
        if (kibana.getRawQuery() != null || kibana.getRawFragment() != null || kibana.getRawUserInfo() != null) {
            throw new IllegalArgumentException("[kibana_url] must be Kibana's base URL, with no query (?), fragment (#) or user "
                + "(user@), got [" + url + "]");
        }
        return kibana;
    }

    /** Checked when a data source or a dataset is created: [timeout] is a number of seconds, at most the limit. */
    static void checkTimeout(Map<String, Object> settings) {
        long timeout = lng(settings, "timeout", 300);
        if (timeout > MAX_TIMEOUT_SECONDS) {
            throw new IllegalArgumentException("[timeout] must be at most " + MAX_TIMEOUT_SECONDS + " (seconds), got [" + timeout + "]");
        }
    }

    /**
     * Fails unless some {@code workflow} data source has exactly this Kibana, space, TLS settings and key role
     * descriptors.
     *
     * <p>Elasticsearch flattens a dataset's settings over its data source's before the storage provider sees them, so
     * at query time a {@code kibana_url} can't be told apart from one a dataset set. The validator refuses those on
     * datasets; this covers the ones stored before it did, by taking the data sources themselves (which only a cluster
     * administrator creates) as the list of Kibanas a user's key may be sent to.
     */
    void requireDataSource(java.util.Collection<Map<String, Object>> dataSources) {
        for (Map<String, Object> ds : dataSources) {
            try {
                if (kibanaUrl.equals(kibanaUrl(str(ds, "kibana_url", null)))
                    && space.equals(str(ds, "space", "default"))
                    && verifyTls == bool(ds, "verify_tls", true)
                    && Objects.equals(caCert, str(ds, "ca_cert", null))
                    && Objects.equals(keyRoleDescriptors, roleDescriptors(ds.get(KEY_ROLE_DESCRIPTORS)))) {
                    return;
                }
            } catch (IllegalArgumentException e) {
                // a data source with no usable kibana_url is nobody's connection
            }
        }
        throw new IllegalArgumentException("dataset [" + location + "] doesn't use the Kibana, space, TLS and key settings of a "
            + "workflow data source: " + DATASOURCE_ONLY_KEYS.stream().sorted().toList() + " can only be set on the data source. Re-create the "
            + "dataset without them");
    }

    /**
     * What makes one run different from another (never credentials): the Kibana, the workflow, its inputs, the step,
     * and what the key it runs with may do.
     */
    String runKey() {
        return kibanaUrl + "|" + space + "|" + workflow + "|" + inputs + "|" + step
            + (keyRoleDescriptors == null ? "" : "|" + Json.sha256(Json.write(keyRoleDescriptors)));
    }

    // Objects.toString: values may be SecureString or numbers; a (String) cast would CCE.
    private static String str(Map<String, Object> config, String key, String fallback) {
        String s = Objects.toString(config.get(key), null);
        return s == null || s.isEmpty() ? fallback : s;
    }

    private static boolean bool(Map<String, Object> config, String key, boolean fallback) {
        Object v = config.get(key);
        return v == null ? fallback : Boolean.TRUE.equals(v) || "true".equalsIgnoreCase(Objects.toString(v));
    }

    private static long lng(Map<String, Object> config, String key, long fallback) {
        Object v = config.get(key);
        if (v == null) {
            return fallback;
        }
        if (v instanceof Number n) {
            return n.longValue();
        }
        try {
            return Long.parseLong(v.toString().trim());
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("[" + key + "] must be a number, got [" + v + "]");
        }
    }
}
