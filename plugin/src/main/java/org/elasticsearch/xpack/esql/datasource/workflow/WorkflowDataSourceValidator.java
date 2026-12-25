/*
 * Kibana Workflows connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.workflow;

import org.elasticsearch.common.ValidationException;
import org.elasticsearch.xpack.esql.datasources.metadata.DataSourceSetting;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceValidator;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * CRUD-time validator for the {@code workflow} data source type. Registering it is what makes
 * {@code PUT /_query/data_source} accept {@code "type": "workflow"}. Connection settings
 * (kibana_url, space, TLS) go on the data source only: a dataset that could set them could send the key of whoever
 * queries it anywhere. So does key_role_descriptors, which says what that key may do. A kibana_url must also pass the
 * cluster's {@link KibanaUrlPolicy}. The workflow settings go on each dataset, or on the data source as defaults.
 * Every dataset is stored with {@code "format": "workflow"}, which is how the file source picks
 * {@link WorkflowFormatReader}: a {@code workflow://} resource has no file extension to go by.
 */
final class WorkflowDataSourceValidator implements DataSourceValidator {

    static final String FORMAT_KEY = "format";

    @Override
    public String type() {
        return WorkflowConfig.TYPE;
    }

    @Override
    public Map<String, DataSourceSetting> validateDatasource(Map<String, Object> datasourceSettings) {
        if (datasourceSettings == null || datasourceSettings.isEmpty()) {
            return Map.of();
        }
        throwIfAny(dataSourceErrors(datasourceSettings));
        Map<String, DataSourceSetting> out = new HashMap<>();
        // Not marked secret: none of them is a credential (the key is made per query, for the querying user), and
        // GET _query/data_source shows them as they are.
        datasourceSettings.forEach((k, v) -> out.put(k, new DataSourceSetting(v, false)));
        return out;
    }

    /** What is wrong with a data source's settings; empty when nothing is. */
    static List<String> dataSourceErrors(Map<String, Object> datasourceSettings) {
        List<String> errors = new ArrayList<>();
        for (String key : datasourceSettings.keySet()) {
            if (WorkflowConfig.CONFIG_KEYS.contains(key) == false) {
                errors.add("unknown setting [" + key + "] for data source type [workflow]; recognised: " + WorkflowConfig.CONFIG_KEYS);
            }
        }
        try {
            WorkflowConfig.checkTimeout(datasourceSettings);
            if (datasourceSettings.get("kibana_url") != null) {
                // https, and a host this cluster allows: checked again for every query, the settings can change
                WorkflowNode.urlPolicy().check(WorkflowConfig.kibanaUrl(datasourceSettings.get("kibana_url").toString()));
            }
            WorkflowConfig.roleDescriptors(datasourceSettings.get(WorkflowConfig.KEY_ROLE_DESCRIPTORS));
        } catch (IllegalArgumentException e) {
            errors.add(e.getMessage());
        }
        return errors;
    }

    @Override
    public Map<String, Object> validateDataset(
        Map<String, DataSourceSetting> datasourceSettings,
        String resource,
        Map<String, Object> datasetSettings
    ) {
        Map<String, Object> dataSource = new HashMap<>();
        if (datasourceSettings != null) {
            datasourceSettings.forEach((k, v) -> dataSource.put(k, v.rawValue()));
        }
        throwIfAny(datasetErrors(dataSource, resource, datasetSettings));
        // the file source picks the reader by format; there is no file extension to go by
        Map<String, Object> out = new HashMap<>(datasetSettings == null ? Map.of() : datasetSettings);
        out.put(FORMAT_KEY, WorkflowFormatReader.FORMAT);
        return Map.copyOf(out);
    }

    /** What is wrong with a dataset of a data source with these settings; empty when nothing is. */
    static List<String> datasetErrors(Map<String, Object> datasourceSettings, String resource, Map<String, Object> datasetSettings) {
        List<String> errors = new ArrayList<>();
        if (WorkflowConfig.handles(resource) == false) {
            errors.add("dataset resource must be workflow://<workflow name or id>, got [" + resource + "]");
        }
        Map<String, Object> merged = new HashMap<>(datasourceSettings);
        if (datasetSettings != null) {
            for (Map.Entry<String, Object> e : datasetSettings.entrySet()) {
                if (FORMAT_KEY.equals(e.getKey())) {
                    if (WorkflowFormatReader.FORMAT.equals(e.getValue()) == false) {
                        errors.add("[format] of a workflow dataset is always [" + WorkflowFormatReader.FORMAT + "], got [" + e.getValue()
                            + "]");
                    }
                    continue;
                }
                if (WorkflowConfig.DATASOURCE_ONLY_KEYS.contains(e.getKey())) {
                    errors.add("[" + e.getKey() + "] can only be set on the data source, not on a dataset: it says where Kibana is, "
                        + "how far to trust it and what the querying user's key may do");
                    continue;
                }
                if (WorkflowConfig.DATASET_KEYS.contains(e.getKey()) == false) {
                    errors.add("unknown dataset setting [" + e.getKey() + "] for data source type [workflow]; recognised: "
                        + WorkflowConfig.DATASET_KEYS);
                }
                merged.put(e.getKey(), e.getValue());
            }
        }
        if (errors.isEmpty()) {
            try {
                WorkflowConfig.checkTimeout(datasetSettings == null ? Map.of() : datasetSettings);
                WorkflowConfig.parse(resource, merged);
            } catch (IllegalArgumentException e) {
                errors.add(e.getMessage());
            }
        }
        return errors;
    }

    private static void throwIfAny(List<String> errors) {
        if (errors.isEmpty() == false) {
            ValidationException e = new ValidationException();
            e.addValidationErrors(errors);
            throw e;
        }
    }
}
