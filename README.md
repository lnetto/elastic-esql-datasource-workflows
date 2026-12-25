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

> **Experimental.** ES|QL Data Federation is experimental in Elasticsearch 9.5 and 9.6 and this plugin uses its
> internal SPI. Each zip works with exactly one Elasticsearch version. Community project, not an official
> Elastic product.

Works on Elasticsearch 9.5.4 and later (tested on 9.5.4 to 9.6.0), with the Kibana of the same version.

> **Upgrading from 0.2.x?** Re-run the dataset `PUT`s below once after installing 0.3.0. Datasets are now read
> through Elasticsearch's file source (9.5.6 and later refuse connectors for `FROM <dataset>`,
> [elastic/elasticsearch#162545](https://github.com/elastic/elasticsearch/pull/162545)), and each dataset records
> `"format": "workflow"`, which the plugin adds when the dataset is created. A dataset created by 0.2.x fails until
> it is re-created. The data source needs nothing.

> **Upgrading from 0.3.0?** A dataset can no longer set `kibana_url`, `space`, `verify_tls` or `ca_cert`: they go
> on the data source (one data source per Kibana and space). Such a dataset is refused on `PUT`, and one made
> earlier fails its queries until it is re-created without them. `timeout` is at most `3600` now; a larger one
> already stored counts as `3600`.

## 1. Install the plugin

Download the zip for your exact Elasticsearch version from [Releases](../../releases/latest), such as `esql-datasource-workflow-0.3.0-es9.5.4.zip`. Zips for new Elasticsearch releases are added automatically within a day. Or build it:

```bash
./build-plugin.sh    # -> dist/esql-datasource-workflow-0.3.0-es9.5.4.zip
ES_VERSION=9.5.5 ./build-plugin.sh    # another Elasticsearch version
```

**Self-managed**, on every node, then restart them one by one:

```bash
bin/elasticsearch-plugin install file:///path/to/esql-datasource-workflow-0.3.0-es9.5.4.zip
echo 'esql.federation.enabled: true' >> config/elasticsearch.yml
```

**Docker**, with the plugin baked into the image:

```bash
docker build -f docker/Dockerfile -t elasticsearch-esql-workflow:9.5.4 .
```

Run it with `-e esql.federation.enabled=true`.

**Elastic Cloud Hosted:**

1. **Deployments → Extensions → Create extension**: type *plugin*, version `9.5.4`, upload the zip.
2. **Edit deployment → Elasticsearch → Manage plugins and extensions**: enable it.
3. **Elasticsearch user settings**: `esql.federation.enabled: true`. Save (rolling restart).

Needs a licence with ES|QL Data Federation (Enterprise or trial), and Kibana Workflows (Kibana 9.5 or later, same
version as Elasticsearch). Check with `GET _cat/plugins`.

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

So whoever queries a dataset needs `read` on it, the `manage_own_api_key` cluster privilege (for that key), and
Kibana's Workflows privilege to run workflows (`workflowsManagement`, e.g. *All*) in the workflow's space. Without
the last one the query fails with Kibana's refusal (`... is unauthorized for user, this action is granted by the
Kibana privileges [workflowsManagement:...]`). A user logged in with an API key can't run workflows this way:
Elasticsearch won't let an API key make one with privileges.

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

One dataset per workflow (and per set of inputs). Name the workflow, or give its id (`workflow://<id>`, the
id in the workflow's URL in Kibana). Prefer the id for anything that matters: Kibana lets two workflows have
the same name, and a dataset whose name matches more than one fails rather than pick one.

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
| `kibana_url` | required | Kibana's base URL, with its base path if it has one and nothing after it (data source only) |
| `space` | `default` | the Kibana space the workflows are in (data source only) |
| `inputs` | `{}` | the workflow's inputs, fixed per dataset |
| `step` | last step with output | whose output becomes rows |
| `path` | found automatically | where the rows are, e.g. `ips` or `hits.hits` |
| `timeout` | `300` | seconds to wait for a run, at most `3600` |
| `verify_tls`, `ca_cert` | `true` | Kibana TLS: trust a PEM CA, or nothing (`false`) (data source only) |

`kibana_url`, `space`, `verify_tls` and `ca_cert` go on the data source only: they decide where the querying
user's key is sent, so only someone who may create data sources sets them. A workflow in another space needs a
data source for that space. The other settings can go on the data source or the dataset; the dataset wins.

Rows are found automatically: an ES|QL response gives its rows and types, a list one row per element
(scalars in a `value` column), a search one per hit, an object holding one list of objects that list;
anything else is one row. Nested objects become dotted columns. Each query runs the workflow once, while
ES|QL plans it: that run's output gives both the columns and the rows, so they always agree. A value missing
from a row is `null`; a run with no rows gives no rows.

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

A syntax like `FROM fetch-lines url=https://…` isn't possible in Elasticsearch 9.5.4. `FROM` only takes
dataset names, `SET` only takes Elasticsearch's own settings, and plugins can't extend the grammar. So
for now it's one dataset per set of inputs.

Datasets on the same workflow with different inputs are separate: each query runs the workflow with its
dataset's inputs, and its columns come from that run.

## Things to know

* **Every query runs the workflow**, including each Discover refresh. Use workflows that only read. (Queries by
  the same user on the same dataset less than 5 s apart share one run: ES|QL reads the dataset several times
  per query, and every read must see the same output.)
* **About 3 s per query** plus the workflow's own time (Kibana's task manager cycle). Not for busy dashboards.
* `WHERE` and `LIMIT` run in ES|QL after the workflow. Filter inside the workflow, or with `inputs`.
* A failed run fails the query with the workflow's error.
* A run's output can be up to 100 MB, nested up to 200 levels deep. More fails the query.

## Security

* **A query runs the workflow author's steps with your privileges.** For the length of the run, Kibana holds a
  key that can do whatever the person running `FROM <dataset>` can, and the workflow's steps are what use it.
  So whoever can edit a workflow that a dataset names, and whoever can create datasets (they choose the
  workflow and its inputs), acts as everyone who queries. Treat both as privileged, and query only datasets
  whose workflows you trust.
* **The data source says where that key is sent.** `kibana_url`, `space` and the TLS settings are the data
  source's alone, and creating data sources takes a cluster privilege. Leave `verify_tls` on.
* **`inputs` are not secret.** They are stored with the dataset and `GET _query/dataset` returns them as they
  are. Don't put passwords or tokens in them; keep those in the workflow's connectors, in Kibana.

## Repository

| path | |
|---|---|
| `plugin/` | the plugin (Java 21, ES 9.5.4) and its tests (a real Kibana 9.5.4 execution) |
| `scripts/release.sh` | builds, tests (e2e) and publishes the zips the release lacks, from this machine |
| `e2e/run.sh` | end-to-end test in a real Elasticsearch and Kibana, for every supported version (`--local` to test this checkout) |
| `docker/` | Elasticsearch image with the plugin baked in |
| `scripts/extract-es-jars.sh` | pulls the SPI jars out of the stock ES image |
