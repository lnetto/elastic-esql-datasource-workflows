#!/usr/bin/env bash
# End-to-end test: the plugin in a real Elasticsearch, with the Kibana of the same version, for every supported version.
#   e2e/run.sh                 every release from minEsVersion on, with the published zips
#   e2e/run.sh --local 9.6.0   one version, built from this checkout
# Creates workflows in Kibana (offline ones: data.set steps, no internet), then the data source, the datasets and the
# queries exactly as the README says, and checks rows and values, one run per query, runs as the querying user, the
# short-lived API key (and its role descriptors), which Kibana URLs the cluster allows, and a cancelled query.
# Needs Docker, jq and gh.
ZIP_PREFIX=esql-datasource-workflow
source "$(dirname "$0")/lib.sh"

KIBANA_SYSTEM_PASSWORD=e2e-kibana-pw
export KIBANA_SYSTEM_PASSWORD

backends_up() { :; }   # Kibana is per version: test_version starts it next to Elasticsearch

kb() {  # kb <method> <path> [json body] [user:password]: Kibana's response body
  local m=$1 p=$2 body=${3:-} auth=${4:-elastic:$ES_PASSWORD}
  if [ -n "$body" ]; then
    curl -s -u "$auth" -X "$m" "$KB_URL$p" -H 'kbn-xsrf: e2e' -H 'Content-Type: application/json' -d "$body"
  else
    curl -s -u "$auth" -X "$m" "$KB_URL$p" -H 'kbn-xsrf: e2e'
  fi
}

kibana_up() {
  es POST /_security/user/kibana_system/_password "{\"password\":\"$KIBANA_SYSTEM_PASSWORD\"}" >/dev/null
  KB_URL="http://127.0.0.1:$(compose port kibana 5601 | cut -d: -f2)"
  local i
  for i in $(seq 1 90); do
    [ "$(kb GET /api/status | jq -r '.status.overall.level // empty' 2>/dev/null)" = available ] && return 0
    sleep 4
  done
  echo "Kibana did not come up:" >&2; compose logs --tail 40 kibana >&2; return 1
}

workflow() {  # workflow <yaml>: creates it; prints its id
  # the first create right after Kibana reports available can still fail, so it is retried
  local r i
  for i in 1 2 3; do
    r=$(kb POST /api/workflows/workflow "$(jq -nc --arg y "$1" '{yaml: $y}')" | jq -r '.id // empty' 2>/dev/null)
    [ -n "$r" ] && break
    sleep 5
  done
  echo "$r"
}
workflow_update() {  # workflow_update <id> <yaml>
  kb PUT "/api/workflows/workflow/$1" "$(jq -nc --arg y "$2" '{yaml: $y}')" | jq -r '.valid // .'
}
runs() {  # runs <workflow id>: how many times it has run
  kb GET "/api/workflows/workflow/$1/executions?size=100" | jq -r '.total // .'
}
keys() {  # how many API keys the plugin has made so far
  es GET '/_security/api_key?name=esql-datasource-workflow' | jq -r '.api_keys | length'
}
setting() {  # setting <name> <json value>: a cluster setting (null puts the default back)
  es PUT /_cluster/settings "{\"persistent\":{\"$1\":$2}}" | jq -r '.acknowledged // .error.reason // .'
}
dataset() {  # dataset <name> <json body>
  es PUT "/_query/dataset/$1" "$2" | jq -r '.acknowledged // .'
}
rowsof() {  # rowsof <column>...: the response's values for those columns, one row per line, cells joined by ,
  jq -r --args '(.columns // []) as $c | ($ARGS.positional | map(. as $n | $c | map(.name) | index($n))) as $ix
    | (.values // [])[] | [ .[$ix[]] | if . == null then "null" elif type == "array" then join("+") else tostring end ] | join(",")' "$@"
}

# --- the workflows (all offline) --------------------------------------------------------------------------------

# The README's two samples fetch from the internet; these have the same names and output shapes, from data.set.
WF_EOL='name: elasticsearch-eol
description: e2e stand-in for the README sample, offline
enabled: true
triggers:
  - type: manual
steps:
  - name: fetch
    type: data.set
    with:
      cycles:
        - { cycle: "9.2", latest: "9.2.3", eol: false, lts: false, releases: 4 }
        - { cycle: "9.1", latest: "9.1.9", eol: "2099-01-01", lts: false, releases: 10 }
        - { cycle: "9.0", latest: "9.0.8", eol: "2025-10-21", lts: false, releases: 9 }
        - { cycle: "8.19", latest: "8.19.9", eol: false, lts: true, releases: 10 }
        - { cycle: "8.18", latest: "8.18.8", eol: "2025-10-15", lts: false, releases: 9 }
        - { cycle: "8.17", latest: "8.17.10", eol: "2025-07-21", lts: false, releases: 11 }
        - { cycle: "7.17", latest: "7.17.29", eol: false, lts: true, releases: 30 }
        - { cycle: "6.8", latest: "6.8.23", eol: "2022-02-10", lts: false, releases: 24 }'

WF_TOR='name: tor-exit-nodes
description: e2e stand-in for the README sample, offline
enabled: true
triggers:
  - type: manual
steps:
  - name: parse
    type: data.set
    with:
      ips: ["185.220.101.1", "185.220.101.22", "185.220.101.200", "185.220.100.5", "192.42.116.16", "204.8.96.10"]'

WF_NESTED='name: e2e-nested
enabled: true
triggers:
  - type: manual
steps:
  - name: people
    type: data.set
    with:
      people:
        - { name: ann, age: 31, address: { city: Lisbon, zip: "1000" }, tags: [admin, ops] }
        - { name: bob, age: 42.5, address: { city: Porto }, tags: [dev] }
        - { name: cy, active: true }'

WF_INPUTS='name: e2e-inputs
enabled: true
triggers:
  - type: manual
inputs:
  - name: greeting
    type: string
    required: true
steps:
  - name: echo
    type: data.set
    with:
      said: "${{ inputs.greeting }}"
      who: e2e'

WF_RUN_ID='name: e2e-run-id
enabled: true
triggers:
  - type: manual
steps:
  - name: id
    type: data.set
    with:
      run: [{ id: "${{ execution.id }}" }]'

WF_DRIFT_1='name: e2e-drift
enabled: true
triggers:
  - type: manual
steps:
  - name: out
    type: data.set
    with:
      rows: [{ k: a, n: 1, extra: x }, { k: b, n: 2, extra: y }]'

WF_DRIFT_2='name: e2e-drift
enabled: true
triggers:
  - type: manual
steps:
  - name: out
    type: data.set
    with:
      rows: [{ k: a, n: one }, { k: b }, { k: c, n: 3, added: true }]'

WF_NEVER_RUN='name: e2e-never-run
enabled: true
triggers:
  - type: manual
steps:
  - name: out
    type: data.set
    with:
      rows: [{ x: 1 }, { x: 2 }]'

# fails offline, at once: nothing listens on port 1
WF_FAILS='name: e2e-fails
enabled: true
triggers:
  - type: manual
steps:
  - name: call
    type: http
    with:
      url: http://127.0.0.1:1/
      method: GET'

WF_SLOW='name: e2e-slow
enabled: true
triggers:
  - type: manual
steps:
  - name: pause
    type: wait
    with:
      duration: 20s
  - name: out
    type: data.set
    with:
      rows: [{ x: 1 }]'

WF_EMPTY='name: e2e-empty
enabled: true
triggers:
  - type: manual
steps:
  - name: out
    type: data.set
    with:
      rows: []'

test_version() {
  es_up kibana || return 1
  check "plugin installed" "$ZIP_PREFIX" "$(es GET '/_cat/plugins?h=component' | sort -u | grep -x "$ZIP_PREFIX" || true)"
  # the plugin's reads and runs, in es-<version>.log
  es PUT /_cluster/settings '{"persistent":{"logger.org.elasticsearch.xpack.esql.datasource.workflow":"DEBUG"}}' >/dev/null
  kibana_up || return 1
  check "Kibana $STACK_VERSION up" "available" "available"

  local id_eol id_tor id_nested id_inputs id_run id_drift id_never id_empty id_fails id_slow
  id_eol=$(workflow "$WF_EOL"); id_tor=$(workflow "$WF_TOR"); id_nested=$(workflow "$WF_NESTED")
  id_inputs=$(workflow "$WF_INPUTS"); id_run=$(workflow "$WF_RUN_ID"); id_drift=$(workflow "$WF_DRIFT_1")
  id_never=$(workflow "$WF_NEVER_RUN"); id_empty=$(workflow "$WF_EMPTY"); id_fails=$(workflow "$WF_FAILS"); id_slow=$(workflow "$WF_SLOW")
  check "workflows created" "10" "$(printf '%s\n' "$id_eol" "$id_tor" "$id_nested" "$id_inputs" "$id_run" "$id_drift" "$id_never" "$id_empty" \
    "$id_fails" "$id_slow" | grep -cE '^[a-z0-9-]+$')"

  # README "2. Create the data source", pointed at this Kibana
  local body
  body=$(awk '/^## 2\./,/^## 3\./' "$REPO_DIR/README.md" | awk '/^PUT _query\/data_source\/workflows/{getline; print; exit}' \
    | sed 's#"kibana_url":"[^"]*"#"kibana_url":"http://kibana:5601"#')
  # this Kibana is http, which sends the querying user's key in clear text: refused until the cluster allows it
  check "http kibana_url refused by default, naming the setting" "~\[kibana_url\] must be https.*esql\.datasource\.workflows\.allow_insecure_http" \
    "$(es PUT /_query/data_source/workflows "$body" | jq -r '.error.reason // .error // .')"
  check "http kibana_url: no data source made" "404" "$(es GET /_query/data_source/workflows '' -o /dev/null -w '%{http_code}')"
  check "allow_insecure_http set through the cluster settings API" "true" "$(setting esql.datasource.workflows.allow_insecure_http true)"
  check "create data source (README)" "true" "$(es PUT /_query/data_source/workflows "$body" | jq -r '.acknowledged // .')"

  # README "4. Create the datasets", as written
  local name n=0 bad=""
  while IFS=$'\t' read -r name body; do
    n=$((n + 1))
    [ "$(dataset "$name" "$body")" = true ] || bad+=" $name"
  done < <(awk '/^## 4\./,/^## 5\./' "$REPO_DIR/README.md" \
           | awk '/^PUT _query\/dataset\//{sub("PUT _query/dataset/",""); name=$0; next} name{print name "\t" $0; name=""}')
  check "README datasets created ($n)" "" "${bad# }"
  check "README lists 2 datasets" "2" "$n"
  check "dataset stored with format workflow" "workflow" \
    "$(es GET /_query/dataset/wf_es_eol | jq -r '[.. | objects | select(has("format")) | .format][0] // .')"

  # README "5. Query", as written
  local q1 q2 r
  q1=$(awk '/^## 5\./,/^## Writing/' "$REPO_DIR/README.md" | awk '/^```esql/{n++; inside=1; next} /^```/{inside=0; next} inside && n==1')
  q2=$(awk '/^## 5\./,/^## Writing/' "$REPO_DIR/README.md" | awk '/^```esql/{n++; inside=1; next} /^```/{inside=0; next} inside && n==2')
  r=$(esql "$q1")
  check "README query 1 (wf_es_eol): rows" "9.0,9.0.8,2025-10-21T00:00:00.000Z|8.18,8.18.8,2025-10-15T00:00:00.000Z|8.17,8.17.10,2025-07-21T00:00:00.000Z|6.8,6.8.23,2022-02-10T00:00:00.000Z" \
    "$(rowsof cycle latest eol_date <<<"$r" | paste -sd'|')$(err <<<"$r")"
  r=$(esql "$q2")
  check "README query 2 (wf_tor_exits): exits" "3" "$(col exits <<<"$r")$(err <<<"$r")"
  check "API keys made for queries are invalidated" "0" \
    "$(es GET '/_security/api_key?name=esql-datasource-workflow' | jq -r '[.api_keys[] | select(.invalidated | not)] | length')"
  check "API keys were made" ">=2" "$(es GET '/_security/api_key?name=esql-datasource-workflow' | jq -r '.api_keys | length')"

  # values and types: a list of objects, with nested objects and scalar lists
  r=$(esql 'FROM wf_es_eol | EVAL l = CASE(lts, 1, 0) | STATS n = COUNT(*), lts = SUM(l), releases = SUM(releases)')
  check "wf_es_eol: 8 rows, 2 lts, 107 releases" "8,2,107" "$(rowsof n lts releases <<<"$r")$(err <<<"$r")"
  r=$(esql 'FROM wf_es_eol | WHERE cycle == "9.2" | KEEP eol, lts, releases')
  check "wf_es_eol: false in a text column, boolean, long" "false,false,4" "$(rowsof eol lts releases <<<"$r")$(err <<<"$r")"
  r=$(esql 'FROM wf_tor_exits | STATS n = COUNT(*)')
  check "wf_tor_exits: a scalar list with path, 6 rows" "6" "$(col n <<<"$r")$(err <<<"$r")"

  dataset wf_nested '{"data_source":"workflows","resource":"workflow://e2e-nested"}' >/dev/null
  r=$(esql 'FROM wf_nested | SORT name | KEEP name, age, address.city, address.zip, tags, active')
  check "wf_nested: nested objects, scalar lists, missing values" "ann,31.0,Lisbon,1000,admin+ops,null|bob,42.5,Porto,null,dev,null|cy,null,null,null,null,true" \
    "$(rowsof name age address.city address.zip tags active <<<"$r" | paste -sd'|')$(err <<<"$r")"
  check "wf_nested: column types" "keyword,double,keyword,boolean" \
    "$(jq -r '[.columns[] | select(.name == "name" or .name == "age" or .name == "address.city" or .name == "active") | .type] | join(",")' <<<"$r")"

  # inputs, by name and by id; another space would need a space
  dataset wf_inputs '{"data_source":"workflows","resource":"workflow://e2e-inputs","settings":{"inputs":{"greeting":"hello from e2e"}}}' >/dev/null
  r=$(esql 'FROM wf_inputs | KEEP said, who')
  check "wf_inputs: the dataset's inputs reach the workflow" "hello from e2e,e2e" "$(rowsof said who <<<"$r")$(err <<<"$r")"
  dataset wf_by_id "{\"data_source\":\"workflows\",\"resource\":\"workflow://$id_tor\",\"settings\":{\"path\":\"ips\"}}" >/dev/null
  r=$(esql 'FROM wf_by_id | STATS n = COUNT(*)')
  check "resource by workflow id" "6" "$(col n <<<"$r")$(err <<<"$r")"

  # one run per query, and the rows are that run's: planning and execution read the same run
  dataset wf_run_id '{"data_source":"workflows","resource":"workflow://e2e-run-id"}' >/dev/null
  local i before after got want ok=""
  for i in 1 2 3; do
    before=$(runs "$id_run")
    r=$(esql 'FROM wf_run_id | KEEP id')
    after=$(runs "$id_run")
    got=$(col id <<<"$r")$(err <<<"$r")
    want=$(kb GET "/api/workflows/workflow/$id_run/executions?size=1" | jq -r '.results[0].id')
    [ "$((after - before))" = 1 ] && [ "$got" = "$want" ] || ok+=" query $i: runs $before->$after, rows from [$got], latest run [$want];"
    sleep 6   # past the reuse window: the next query is a new run
  done
  check "3 queries: one run each, rows from that run" "" "${ok# }"

  # a workflow that has never run: the query runs it once, and it is the query's run
  dataset wf_never '{"data_source":"workflows","resource":"workflow://e2e-never-run"}' >/dev/null
  check "never-run workflow: no runs yet" "0" "$(runs "$id_never")"
  r=$(esql 'FROM wf_never | STATS n = COUNT(*), s = SUM(x)')
  check "never-run workflow: first query's rows" "2,3" "$(rowsof n s <<<"$r")$(err <<<"$r")"
  check "never-run workflow: ran once for its first query" "1" "$(runs "$id_never")"

  # the output changes shape between queries: the next query has the new columns, values missing are nulls
  dataset wf_drift '{"data_source":"workflows","resource":"workflow://e2e-drift","settings":{"path":"rows"}}' >/dev/null
  r=$(esql 'FROM wf_drift | SORT k | KEEP k, n, extra')
  check "drift: first shape" "a,1,x|b,2,y" "$(rowsof k n extra <<<"$r" | paste -sd'|')$(err <<<"$r")"
  check "drift: workflow changed" "true" "$(workflow_update "$id_drift" "$WF_DRIFT_2")"
  sleep 6
  r=$(esql 'FROM wf_drift | SORT k')
  check "drift: new shape, no error, nulls where values are missing" "a,one,null|b,null,null|c,3,true" \
    "$(rowsof k n added <<<"$r" | paste -sd'|')$(err <<<"$r")"
  check "drift: n is now text, extra is gone" "keyword|" \
    "$(jq -r '[.columns[] | select(.name == "n") | .type][0]' <<<"$r")|$(jq -r '[.columns[] | select(.name == "extra") | .name][0] // empty' <<<"$r")"

  # no rows
  dataset wf_empty '{"data_source":"workflows","resource":"workflow://e2e-empty","settings":{"path":"rows"}}' >/dev/null
  r=$(esql 'FROM wf_empty | STATS n = COUNT(*)')
  check "empty output: zero rows, no error" "0" "$(col n <<<"$r")$(err <<<"$r")"

  # errors reach the user with their reason
  dataset wf_missing '{"data_source":"workflows","resource":"workflow://no-such-workflow"}' >/dev/null
  r=$(esql 'FROM wf_missing | LIMIT 1')
  check "unknown workflow: clear error" "~no workflow named or with id \[no-such-workflow\]" "$(err <<<"$r")"
  dataset wf_bad_step '{"data_source":"workflows","resource":"workflow://e2e-nested","settings":{"step":"nope"}}' >/dev/null
  r=$(esql 'FROM wf_bad_step | LIMIT 1')
  check "unknown step: clear error" "~step \[nope\] produced no output" "$(err <<<"$r")"
  dataset wf_fails '{"data_source":"workflows","resource":"workflow://e2e-fails"}' >/dev/null
  r=$(esql 'FROM wf_fails | LIMIT 1')
  check "failed run: the workflow's error" "~run [0-9a-f-]+ ended failed.*ECONNREFUSED" "$(err <<<"$r")"
  dataset wf_slow '{"data_source":"workflows","resource":"workflow://e2e-slow","settings":{"timeout":3}}' >/dev/null
  r=$(esql 'FROM wf_slow | LIMIT 1')
  check "run longer than [timeout]: clear error" "~still [a-z_]+ after 3s \\(raise \\[timeout\\]\\)" "$(err <<<"$r")"
  check "dataset with an unknown setting refused" "~unknown dataset setting \[colour\]" \
    "$(es PUT /_query/dataset/wf_bad '{"data_source":"workflows","resource":"workflow://e2e-nested","settings":{"colour":"red"}}' | jq -r '.error.reason // .error // .')"
  # where Kibana is belongs to the data source: a dataset could send the querying user's key anywhere
  check "dataset setting kibana_url refused" "~\[kibana_url\] can only be set on the data source" \
    "$(es PUT /_query/dataset/wf_redirect '{"data_source":"workflows","resource":"workflow://e2e-nested","settings":{"kibana_url":"http://127.0.0.1:1"}}' | jq -r '.error.reason // .error // .')"
  check "dataset setting kibana_url: no dataset made" "404" "$(es GET /_query/dataset/wf_redirect '' -o /dev/null -w '%{http_code}')"

  # which Kibana the key may be sent to is the cluster's to limit: when a data source is created, and again per query
  local made
  check "allowed_kibana_hosts: a pattern that is no host is refused" "~allowed_kibana_hosts" \
    "$(setting esql.datasource.workflows.allowed_kibana_hosts '["https://kibana"]')"
  check "allowed_kibana_hosts set to another host" "true" "$(setting esql.datasource.workflows.allowed_kibana_hosts '["*.kb.example.com","kb.example.com:9243"]')"
  check "data source on a host not allowed: refused" "~\[kibana_url\] host \[kibana:5601\] is not one this cluster allows.*allowed_kibana_hosts" \
    "$(es PUT /_query/data_source/workflows_elsewhere '{"type":"workflow","settings":{"kibana_url":"http://kibana:5601"}}' | jq -r '.error.reason // .error // .')"
  check "data source on an allowed host: accepted" "true" \
    "$(es PUT /_query/data_source/workflows_allowed '{"type":"workflow","settings":{"kibana_url":"https://a.kb.example.com"}}' | jq -r '.acknowledged // .')"
  es DELETE /_query/data_source/workflows_allowed >/dev/null
  made=$(keys)
  r=$(esql 'FROM wf_es_eol | LIMIT 1')
  check "query of a data source whose host is no longer allowed: refused" "~is not one this cluster allows.*allowed_kibana_hosts" "$(err <<<"$r")"
  check "host not allowed: no API key made" "$made" "$(keys)"
  check "allowed_kibana_hosts naming this Kibana" "true" "$(setting esql.datasource.workflows.allowed_kibana_hosts '["kibana:5601"]')"
  r=$(esql 'FROM wf_es_eol | STATS n = COUNT(*)')
  check "query with the host allowed again" "8" "$(col n <<<"$r")$(err <<<"$r")"
  check "allowed_kibana_hosts back to any host" "true" "$(setting esql.datasource.workflows.allowed_kibana_hosts null)"
  check "allow_insecure_http back to false" "true" "$(setting esql.datasource.workflows.allow_insecure_http null)"
  made=$(keys)
  r=$(esql 'FROM wf_es_eol | LIMIT 1')
  check "query of an http data source once http is no longer allowed: refused" "~must be https.*allow_insecure_http" "$(err <<<"$r")"
  check "http not allowed: no API key made" "$made" "$(keys)"
  check "allow_insecure_http on again" "true" "$(setting esql.datasource.workflows.allow_insecure_http true)"

  # the key can be limited by the data source (README "Security", as written but for the URL)
  body=$(awk '/^ *PUT _query\/data_source\/workflows_limited/{inside=1; next} /^ *```/{inside=0} inside' "$REPO_DIR/README.md" \
    | jq -c '.settings.kibana_url = "http://kibana:5601"')
  check "README's key_role_descriptors example is JSON" "run-workflows" "$(jq -r '.settings.key_role_descriptors | keys[0]' <<<"$body")"
  check "create data source with key_role_descriptors (README)" "true" "$(es PUT /_query/data_source/workflows_limited "$body" | jq -r '.acknowledged // .')"
  dataset wf_limited '{"data_source":"workflows_limited","resource":"workflow://e2e-nested"}' >/dev/null
  r=$(esql 'FROM wf_limited | STATS n = COUNT(*)')
  check "limited key: the README's descriptors are enough to run a workflow" "3" "$(col n <<<"$r")$(err <<<"$r")"
  check "key_role_descriptors with nothing for Kibana: data source accepted" "true" \
    "$(es PUT /_query/data_source/workflows_nokibana '{"type":"workflow","settings":{"kibana_url":"http://kibana:5601","key_role_descriptors":{"indices-only":{"indices":[{"names":["logs-*"],"privileges":["read"]}]}}}}' | jq -r '.acknowledged // .')"
  dataset wf_nokibana '{"data_source":"workflows_nokibana","resource":"workflow://e2e-nested"}' >/dev/null
  r=$(esql 'FROM wf_nokibana | LIMIT 1')
  check "limited key without Kibana privileges: Kibana refuses it, though the user is a superuser" "~Kibana .* failed: HTTP 40[13]" "$(err <<<"$r")"
  check "key_role_descriptors that are no role descriptors: refused" "~\[key_role_descriptors\]" \
    "$(es PUT /_query/data_source/workflows_badkey '{"type":"workflow","settings":{"kibana_url":"http://kibana:5601","key_role_descriptors":{"a":{"indexes":[]}}}}' | jq -r '.error.reason // .error // .')"
  check "dataset setting key_role_descriptors refused" "~\[key_role_descriptors\] can only be set on the data source" \
    "$(es PUT /_query/dataset/wf_widen '{"data_source":"workflows_limited","resource":"workflow://e2e-nested","settings":{"key_role_descriptors":{"all":{"cluster":["all"]}}}}' | jq -r '.error.reason // .error // .')"

  # a cancelled query stops waiting, cancels its run in Kibana and gives up its key
  dataset wf_cancel '{"data_source":"workflows","resource":"workflow://e2e-slow"}' >/dev/null
  before=$(runs "$id_slow")
  esql 'FROM wf_cancel | LIMIT 1' >"$WORK/cancelled.json" &
  local query=$! started=$SECONDS
  sleep 8   # the run has started and is in its 20s wait
  check "cancelled query: its run had started" "$((before + 1))" "$(runs "$id_slow")"
  es POST '/_tasks/_cancel?actions=indices:data/read/esql*' >/dev/null
  wait "$query" || true
  check "cancelled query: answers at once, not after the run's 20s" "yes" "$([ $((SECONDS - started)) -lt 15 ] && echo yes || echo "after $((SECONDS - started))s")"
  check "cancelled query: says so" "~[Cc]ancel" "$(err <"$WORK/cancelled.json")"
  got=""
  for i in $(seq 1 10); do
    got=$(kb GET "/api/workflows/workflow/$id_slow/executions?size=1" | jq -r '.results[0].status // .')
    [[ "$got" =~ ^cancel ]] && break
    sleep 1
  done
  check "cancelled query: Kibana cancelled the run" "~^cancel" "$got"
  check "cancelled query: its API key is invalidated" "0" \
    "$(es GET '/_security/api_key?name=esql-datasource-workflow' | jq -r '[.api_keys[] | select(.invalidated | not)] | length')"

  # runs as the querying user (README "2. Create the data source")
  local es_part='{"cluster":["manage_own_api_key"],"indices":[{"names":["wf_*"],"privileges":["read"]}]}'
  kb PUT /api/security/role/e2e_wf_runner "$(jq -nc --argjson e "$es_part" \
    '{elasticsearch: $e, kibana: [{base: [], feature: {workflowsManagement: ["all"]}, spaces: ["*"]}]}')" >/dev/null
  kb PUT /api/security/role/e2e_wf_noflow "$(jq -nc --argjson e "$es_part" '{elasticsearch: $e, kibana: []}')" >/dev/null
  es PUT /_security/user/e2e_runner '{"password":"e2e-runner-pw","roles":["e2e_wf_runner"]}' >/dev/null
  es PUT /_security/user/e2e_noflow '{"password":"e2e-noflow-pw","roles":["e2e_wf_noflow"]}' >/dev/null
  sleep 6
  r=$(esql 'FROM wf_run_id | KEEP id' e2e_runner:e2e-runner-pw)
  got=$(col id <<<"$r")
  check "runs as e2e_runner: query answers" "~^[0-9a-f-]{36}$" "$got$(err <<<"$r")"
  check "runs as e2e_runner: Kibana recorded e2e_runner" "e2e_runner" "$(kb GET "/api/workflows/executions/$got" | jq -r '.executedBy // .')"
  r=$(esql 'FROM wf_run_id | KEEP id' e2e_noflow:e2e-noflow-pw)
  check "no Workflows privilege: Kibana's refusal" "~unauthorized for user.*workflowsManagement" "$(err <<<"$r")"
  check "API keys all invalidated at the end" "0" \
    "$(es GET '/_security/api_key?name=esql-datasource-workflow' | jq -r '[.api_keys[] | select(.invalidated | not)] | length')"
}

main
