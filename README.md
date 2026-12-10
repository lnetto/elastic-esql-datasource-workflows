# elastic-esql-datasource-workflows

An **ES|QL Data Federation** connector that makes a **Kibana workflow** a data source.
`FROM <dataset>` runs the workflow **as the user running the query**, waits for it, and returns its output
as rows. No credentials to store.

```esql
FROM wf_tor_exits                               // runs the "tor-exit-nodes" workflow
| EVAL ip = TO_IP(value)
| WHERE CIDR_MATCH(ip, "185.220.0.0/16")
| STATS exits = COUNT(*)
```

Anything a workflow can reach (a URL via `http`, a connector, an Elasticsearch request, data built with
`data.set`) becomes queryable with `WHERE`, `EVAL`, `STATS`, `LOOKUP JOIN` and the rest.

> **Experimental.** ES|QL Data Federation is experimental in Elasticsearch 9.5 and 9.6 and this plugin uses
> its internal SPI. Each zip works with exactly one Elasticsearch version. Community project, not an official
> Elastic product.

| Elasticsearch | |
|---|---|
| 9.6.0 | supported |
| 9.5.7 | supported from plugin 0.3.0 (the 0.2.1 zip for 9.5.7 installs but every query fails) |
| 9.5.4 to 9.5.6 | supported |
| Elastic Cloud Serverless | not possible: Serverless projects don't accept custom plugins |

## 1. Install the plugin

Download the zip for your exact Elasticsearch version from [Releases](../../releases/latest), such as `esql-datasource-workflow-0.3.0-es9.6.0.zip`. Zips for new Elasticsearch releases are added automatically within a day. Or build it:

```bash
./build-plugin.sh    # -> dist/esql-datasource-workflow-0.3.0-es9.6.0.zip
ES_VERSION=9.5.7 ./build-plugin.sh    # another Elasticsearch version
```

**Self-managed**, on every node, then restart them one by one:

```bash
bin/elasticsearch-plugin install file:///path/to/esql-datasource-workflow-0.3.0-es9.6.0.zip
echo 'esql.federation.enabled: true' >> config/elasticsearch.yml
```

**Docker**, with the plugin baked into the image:

```bash
docker build -f docker/Dockerfile -t elasticsearch-esql-workflow:9.6.0 .
```

Run it with `-e esql.federation.enabled=true`.

**Elastic Cloud Hosted:**

1. **Deployments → Extensions → Create extension**: type *plugin*, version `9.6.0`, upload the zip.
2. **Edit deployment → Elasticsearch → Manage plugins and extensions**: enable it.
3. **Elasticsearch user settings**: `esql.federation.enabled: true`. Save (rolling restart).

Needs a licence with ES|QL Data Federation (Enterprise or trial). Check with `GET _cat/plugins`.

**Upgrading Elasticsearch:** remove the old zip and install the one for the new version on each node
(`bin/elasticsearch-plugin remove esql-datasource-workflow`). When you cross from 9.5.6 or earlier to 9.5.7
or later, also **`PUT` every workflow dataset again** with the same body. From 9.5.7 Elasticsearch reads a
dataset only through its file source, so the plugin stores `"format": "workflow"` on each dataset when you
`PUT` it; datasets stored before that don't have it.

## 2. Create the data source

It only needs your Kibana's URL (on Elastic Cloud, the deployment's Kibana endpoint; Elasticsearch must be
able to reach it). Kibana's Data Federation UI can't create this type, so use **Dev Tools**:

```
PUT _query/data_source/workflows
{"type":"workflow","settings":{"kibana_url":"https://my-deployment.kb.us-east-1.aws.elastic-cloud.com"}}
```

There's no key to store. For each query the plugin makes a short-lived API key for the person running it,
calls Kibana with it, and invalidates it straight after, so the workflow runs with *their* privileges and
Kibana records them as the one who ran it.

So whoever queries needs, besides `read` on the dataset's name: the cluster privilege `manage_own_api_key`,
the Kibana **Workflows** privileges to read and execute workflows and read executions, and whatever the
workflow's steps need (an `http` step needs Kibana's **Actions and Connectors** read privilege).

## 3. Create the sample workflows

Two samples: fetch a URL, maybe parse it, return rows. In **Kibana → Workflows**, create each one.

**`elasticsearch-eol`**: JSON. The `http` step parses a JSON response for you, so one step is enough.

```yaml
name: elasticsearch-eol
description: Elasticsearch release cycles and end-of-life dates, from endoflife.date
enabled: true
triggers:
  - type: manual
steps:
  - name: fetch
    type: http
    with:
      url: https://endoflife.date/api/elasticsearch.json
      method: GET
```

**`tor-exit-nodes`**: plain text. A text body arrives base64-encoded: decode it, then split it into lines.

```yaml
name: tor-exit-nodes
description: Tor exit node IPs, one row per IP
enabled: true
triggers:
  - type: manual
steps:
  - name: fetch
    type: http
    with:
      url: https://check.torproject.org/torbulkexitlist
      method: GET
  - name: parse
    type: data.set
    with:
      ips: "${{ steps.fetch.output.data | base64_decode | strip | split: '\n' }}"
```

## 4. Create the datasets

One dataset per workflow (and per set of inputs). Name the workflow, or give its id:

```
PUT _query/dataset/wf_es_eol
{"data_source":"workflows","resource":"workflow://elasticsearch-eol"}

PUT _query/dataset/wf_tor_exits
{"data_source":"workflows","resource":"workflow://tor-exit-nodes","settings":{"path":"ips"}}
```

`wf_tor_exits` sets `path` because that workflow's output is `{"ips": [...]}`.

| setting | default | |
|---|---|---|
| `resource` | | `workflow://<name or id>`, spaces as `%20` |
| `kibana_url` | required | Kibana's base URL |
| `space` | `default` | the Kibana space the workflow is in |
| `inputs` | `{}` | the workflow's inputs, fixed per dataset |
| `step` | last step with output | whose output becomes rows |
| `path` | found automatically | where the rows are, e.g. `ips` or `hits.hits` |
| `timeout` | `300` | seconds to wait for a run |
| `verify_tls`, `ca_cert` | `true` | Kibana TLS: trust a PEM CA, or nothing (`false`) |

Any setting can go on the data source or the dataset; the dataset wins.

Rows are found automatically: an ES|QL response gives its rows and types, a list one row per element
(scalars in a `value` column), a search one per hit, an object holding one list of objects that list;
anything else is one row. Nested objects become dotted columns. The columns come from the workflow's
latest completed run, so planning doesn't run it (a workflow that has never completed runs once, and that
run is the query's).

## 5. Query

```esql
FROM wf_es_eol                                  // 12 rows: cycle, latest, eol, lts, …
| WHERE eol != "false"
| EVAL eol_date = DATE_PARSE("yyyy-MM-dd", eol)
| WHERE eol_date < NOW()
| KEEP cycle, latest, eol_date | SORT eol_date DESC
```

```esql
FROM wf_tor_exits                               // one row per IP, in column `value`
| EVAL ip = TO_IP(value)
| WHERE CIDR_MATCH(ip, "185.220.101.0/24")
| STATS exits = COUNT(*)
```

## Writing your own workflow

Any workflow works. It needs no special structure, only a `manual` trigger so it can be run on demand.

* **It runs in full on every query.** Every step runs, including ones with side effects (a Slack message,
  a case, an index write, an AI connector call). ES|QL only reads the output.
* **The output is whatever one step returns.** By default that's the last step that produced output; pick
  another with `step`. A JSON object or list works best. A single result, such as an AI step's answer, is one
  row: a scalar goes in column `value`, an object's fields become columns.
* **Make rows.** Return a list (one row each), a search response, an ES|QL response, or an object holding
  one list of objects. Point `path` at anything else. Text from `http` arrives base64-encoded: decode it
  (see `tor-exit-nodes`).
* **Binary data, like images:** return a URL, or the base64 as a string. ES|QL holds it as a `keyword`
  and can't display it.
* **Inputs** are declared in the workflow and set per dataset:

```yaml
name: fetch-lines
enabled: true
triggers:
  - type: manual
inputs:
  - name: url
    type: string
    required: true
steps:
  - name: fetch
    type: http
    with:
      url: "${{ inputs.url }}"
      method: GET
  - name: parse
    type: data.set
    with:
      lines: "${{ steps.fetch.output.data | base64_decode | strip | split: '\n' }}"
```

```
PUT _query/dataset/wf_tor_exits
{"data_source":"workflows","resource":"workflow://fetch-lines",
 "settings":{"path":"lines","inputs":{"url":"https://check.torproject.org/torbulkexitlist"}}}
```

### Inputs at query time

A syntax like `FROM fetch-lines url=https://…` isn't possible in Elasticsearch 9.6.0. `FROM` only takes
dataset names, `SET` only takes Elasticsearch's own settings, and plugins can't extend the grammar. So
for now it's one dataset per set of inputs.

One caveat: columns come from the workflow's *latest* completed run, whatever its inputs were. Datasets
on the same workflow with differently shaped output can see each other's columns. Give those their own
workflows.

## Things to know

* **Every query runs the workflow**, including each Discover refresh. Use workflows that only read.
* **About 3 s per query** plus the workflow's own time (Kibana's task manager cycle). Not for busy dashboards.
* `WHERE` and `LIMIT` run in ES|QL after the workflow. Filter inside the workflow, or with `inputs`.
* A failed run fails the query with the workflow's error.

## Repository

| path | |
|---|---|
| `plugin/` | the plugin (Java 21) and its tests (a real Kibana 9.5.4 execution) |
| `plugin/src/main` | what every version shares: Kibana client, per-user key, output to rows |
| `plugin/src/filesource` | Elasticsearch 9.5.7 and later: a storage provider and a format reader |
| `plugin/src/connector` | Elasticsearch before 9.5.7: a connector |
| `plugin/src/compat` | the SPI differences between the releases `filesource` builds for |
| `docker/` | Elasticsearch image with the plugin baked in |
| `scripts/extract-es-jars.sh` | pulls the SPI jars out of the stock ES image |
