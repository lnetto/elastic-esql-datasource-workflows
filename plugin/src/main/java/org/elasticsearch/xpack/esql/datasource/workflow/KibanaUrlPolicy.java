/*
 * Kibana Workflows connector for ES|QL Data Federation.
 */
package org.elasticsearch.xpack.esql.datasource.workflow;

import java.net.URI;
import java.util.List;
import java.util.Locale;

/**
 * Which Kibana URLs this cluster lets a data source name: every query sends that URL a key made for whoever runs it,
 * so the cluster's operator can say more than "whoever may create a data source decides".
 *
 * <pre>
 *   esql.datasource.workflows.allowed_kibana_hosts   host patterns; empty (the default) allows any host
 *   esql.datasource.workflows.allow_insecure_http    false (the default) refuses http:// URLs
 * </pre>
 * A host pattern is a host ({@code kb.example.com}) or a wildcard for every host under a suffix
 * ({@code *.kb.example.com}: one or more labels, never the suffix itself), with an optional {@code :port}. Without a
 * port any port matches; with one, the URL's port (443 for https and 80 for http when it names none) must be that one.
 * Checked when a data source is created and again for every query, before a key is made.
 */
record KibanaUrlPolicy(List<HostPattern> allowedHosts, boolean allowInsecureHttp) {

    static final String ALLOWED_HOSTS_SETTING = "esql.datasource.workflows.allowed_kibana_hosts";
    static final String ALLOW_INSECURE_HTTP_SETTING = "esql.datasource.workflows.allow_insecure_http";

    /** With neither setting set: any host, https only. */
    static final KibanaUrlPolicy DEFAULT = new KibanaUrlPolicy(List.of(), false);

    static KibanaUrlPolicy of(List<String> patterns, boolean allowInsecureHttp) {
        return new KibanaUrlPolicy(patterns.stream().map(HostPattern::parse).toList(), allowInsecureHttp);
    }

    /** Throws unless {@code kibana} (already a valid base URL, {@link WorkflowConfig#kibanaUrl}) may be called. */
    void check(URI kibana) {
        boolean http = "http".equalsIgnoreCase(kibana.getScheme());
        if (http && allowInsecureHttp == false) {
            throw new IllegalArgumentException("[kibana_url] must be https, got [" + kibana + "]: every query sends Kibana an API key "
                + "of the querying user, which http would send in clear text. To allow http anyway (testing only), set the cluster "
                + "setting [" + ALLOW_INSECURE_HTTP_SETTING + "] to true");
        }
        if (allowedHosts.isEmpty()) {
            return;
        }
        String host = kibana.getHost().toLowerCase(Locale.ROOT);
        int port = kibana.getPort() >= 0 ? kibana.getPort() : http ? 80 : 443;
        for (HostPattern p : allowedHosts) {
            if (p.matches(host, port)) {
                return;
            }
        }
        throw new IllegalArgumentException("[kibana_url] host [" + kibana.getHost() + (kibana.getPort() >= 0 ? ":" + kibana.getPort() : "")
            + "] is not one this cluster allows: see the cluster setting [" + ALLOWED_HOSTS_SETTING + "]");
    }

    /** {@code host} is lower case, a wildcard's without its {@code *}: {@code .kb.example.com}. {@code port} -1: any. */
    record HostPattern(String host, boolean wildcard, int port) {

        static HostPattern parse(String pattern) {
            String p = pattern == null ? "" : pattern.trim().toLowerCase(Locale.ROOT);
            String host = p;
            int port = -1;
            // an IPv6 address is written as in a URL, [::1] or [::1]:5601, so its colons aren't taken for a port's
            int colon = p.startsWith("[") ? p.indexOf(':', Math.max(0, p.indexOf(']'))) : p.lastIndexOf(':');
            if (colon >= 0) {
                host = p.substring(0, colon);
                try {
                    port = Integer.parseInt(p.substring(colon + 1));
                } catch (NumberFormatException e) {
                    port = 0;
                }
                if (port < 1 || port > 65535) {
                    throw invalid(pattern);
                }
            }
            boolean wildcard = host.startsWith("*.");
            if (wildcard) {
                host = host.substring(1);
            }
            // what is left is a host and nothing else: no scheme, path, user, space or second wildcard
            if (host.isEmpty() || host.equals(".") || host.matches("[a-z0-9._\\-\\[\\]:]+") == false
                || (host.startsWith("[") != host.endsWith("]")) || (host.contains(":") && host.startsWith("[") == false)
                || (wildcard && host.startsWith("[")) || (wildcard == false && host.startsWith("."))) {
                throw invalid(pattern);
            }
            return new HostPattern(host, wildcard, port);
        }

        private static IllegalArgumentException invalid(String pattern) {
            return new IllegalArgumentException("[" + ALLOWED_HOSTS_SETTING + "] takes hosts such as [kb.example.com], "
                + "[*.kb.example.com] or [kibana.internal:5601], got [" + pattern + "]");
        }

        boolean matches(String urlHost, int urlPort) {
            if (port >= 0 && port != urlPort) {
                return false;
            }
            return wildcard ? urlHost.length() > host.length() && urlHost.endsWith(host) : urlHost.equals(host);
        }
    }
}
