# Configuration

The config format is the product; everything else is implementation. Three fully
commented files, each covering a different shape:

| File | Pagination | Incremental mark | Credentials |
|---|---|---|---|
| [`github.yaml`](../examples/github.yaml) | `link_header` | a `since` parameter | token |
| [`bitbucket.yaml`](../examples/bitbucket.yaml) | `page` | in a query expression, no narrowing | none |
| [`jira.yaml`](../examples/jira.yaml) | `cursor` | in a query expression, narrowed by `format` | email + token |

Start with `bitbucket.yaml`: it runs as written with no credentials, and it
covers the rate-limit counter that cannot be read verbatim.

## Sources

```yaml
sources:
  github:
    base_url: https://api.github.com
    auth:
      type: bearer            # none | bearer | basic | api_key | oauth2_client_credentials
      token: ${GITHUB_TOKEN}  # ${ENV}, file:/path, or an inline literal (linted)
    headers:
      Accept: application/vnd.github+json
    budget:
      requests_per_hour: 5000 # fallback ceiling, used until the API says otherwise
      observe:                # or leave it out: X-RateLimit-*, RateLimit-* and
        remaining_header: X-RateLimit-Remaining   # X-Rate-Limit-* are detected
        limit_header: X-RateLimit-Limit
        reset_header: X-RateLimit-Reset
        reset_format: unix_seconds  # unix_seconds | unix_millis | delta_seconds | http_date
      utilization: 0.8        # fraction of the measured budget siphon will spend
    conditional_requests: true
    timeout: 30s
    retry:
      max_attempts: 5
      initial_backoff: 1s
      max_backoff: 5m
```

### OAuth 2.0 client credentials

```yaml
    auth:
      type: oauth2_client_credentials
      token_url: https://login.example.com/oauth2/token
      client_id: ${APP_CLIENT_ID}
      client_secret: ${APP_CLIENT_SECRET}
```

siphon posts `grant_type=client_credentials` with the client id and secret as
a form to `token_url` before the source's first request, and sends the
`access_token` it gets back as a bearer token. The token is reused until the
API answers 401. siphon then requests a new token and repeats the request once.
A second 401, or a token request the endpoint refuses, is a fatal response like
any other. The token URL must be HTTPS, or HTTP on a loopback address, because
the secret travels in the request body.

## Streams

```yaml
streams:
  - name: issues
    source: github
    freshness: 15m            # required, unless priority is best_effort
    priority: high            # high | normal | low | best_effort
    direction: forward        # forward (incremental) | backward (historical walk)
    quarantine_after: 3       # consecutive fatal failures before a page is skipped
    request:
      path: /repos/{{ owner }}/{{ repo }}/issues
      params: { state: all, per_page: 100 }
      headers: {}
    vars:
      owner: rust-lang
      repo: rust
    pagination:
      strategy: link_header
      rel: next
    records:
      path: $                 # JSONPath to the record array
      primary_key: $.id
      cursor:
        field: $.updated_at
        type: rfc3339         # rfc3339 | unix_seconds | unix_millis | integer | string
        param: since          # injected into the next sync's query
    write:
      mode: upsert
```

## Records that arrive late

Some APIs list a record only once it is ready - a call after it is processed -
which can be after records stamped later have already been seen. A mark at the
newest stamp then skips the late one. `lookback` starts each walk that far
before the stored mark:

```yaml
    records:
      cursor:
        field: $.metaData.started
        type: rfc3339
        lookback: 2d
```

The overlap is re-read every walk; unchanged records are recognised by hash and
not rewritten. The stored mark is not rewound, only the one sent. `lookback`
applies to timestamp cursors without a `window`.

## Read queries sent as POST

Some APIs take their read query as a JSON body - a search endpoint with a
filter object, say. `method: post` sends one:

```yaml
    request:
      method: post              # get (default) | post
      path: /v2/calls/search
      body:                     # a mapping; strings may carry {{ vars }} and {{ cursor }}
        filter:
          fromDateTime: "{{ cursor }}"
        fields: [id, started]
    pagination:
      strategy: cursor
      cursor_param: cursor      # set as a top-level body key, not a query parameter
      cursor_path: $.records.cursor
```

A `post` carries its paging in the body: the paginator's parameters, and a
`cursor.param` mark, are set as top-level keys of the configured body, as
strings. `request.params` still go in the query string. `body` without
`method: post` is refused. A `post` is never sent conditionally, because there
is no URL that identifies its answer. It is still a read: siphon never writes
to the source (NG2).

## Incremental marks on APIs with a query language

Some APIs do not take a `since` parameter; the mark is one clause of an
expression - JQL, SOQL, an OData `$filter`. Interpolate `{{ cursor }}` into the
parameter instead of declaring `cursor.param`:

```yaml
    request:
      path: /rest/api/3/search/jql
      params:
        jql: 'project = {{ project }} AND updated >= "{{ cursor }}" ORDER BY updated ASC'
    records:
      cursor:
        field: $.fields.updated
        type: rfc3339
        format: "%Y-%m-%d %H:%M"    # how to write the mark back
        initial: "1970-01-01 00:00" # the mark before anything is stored
```

`format` exists because APIs routinely accept a narrower timestamp than they
emit, and the failure when they do is silent. Jira returns
`2021-05-04T22:10:32.221+0100`; feeding that straight back into JQL is
**accepted and matches nothing**, so a stream would report `ok` forever while
mirroring no new data. The mark is stored exactly as it arrived and narrowed
only on the way out, in the offset it arrived in - re-rendering in UTC would
silently re-fetch an extra hour of history every run.

`initial` is required whenever `{{ cursor }}` is used: the first run has no
stored mark, and there is nothing sensible to substitute. Declaring both
`{{ cursor }}` and `cursor.param` is refused rather than guessed at.

The `rfc3339` type also accepts the basic-format offset that Java-based APIs
emit (`+0100` rather than `+01:00`). That is not strictly RFC 3339, but
rejecting it means the mark never advances and the mirror re-walks its whole
history forever while reporting success - a much worse failure than a liberal
parser.

## Bounded windows

Some APIs refuse an open-ended `since`: they want a `from` and a `to`, and cap
how far apart the two may be. `window` bounds each walk:

```yaml
    request:
      params:
        lastModStartDate: "{{ cursor }}"
        lastModEndDate: "{{ window_end }}"
    records:
      cursor:
        field: $.cve.lastModified
        type: rfc3339
        format: "%Y-%m-%dT%H:%M:%S%.3fZ"
        initial: "2002-01-01T00:00:00.000Z"
        window: 120d
```

`{{ window_end }}` is the mark plus `window`, or now if that is sooner, written
in `format`. A completed walk stores the window's end as the mark - the window
is covered up to there whatever its newest record says, which also means a
record field that will not parse costs nothing. A window that ended short of
now is followed by the next one in the same run, so a backfill from `initial`
walks every window back to back rather than one per freshness interval.

`window` needs `{{ window_end }}` in the request and an `initial` that reads as
an instant, and each one without the other is refused. An interrupted window is
walked again from its first page rather than resumed: its end was "now", which
has since moved, so the old page offsets no longer describe the same results.
A windowed stream is never sent conditionally.

## One block, many streams

Mirroring twenty projects from one API means twenty streams differing in a single
value. Writing them out is how a config stops being reviewable, and generating
them from a script means the config nobody can read is the only one that exists.
`for_each` expands one block into one stream per value:

```yaml
streams:
  - name: issues_{{ project }}     # must vary, or the expansions collide
    for_each:
      project: [ABC, DEF, GHI]
    request:
      path: /rest/api/3/search/jql
      params:
        jql: 'project = "{{ project }}" AND updated >= "{{ cursor }}"'
    # ...the rest of the block, written once
```

Each expansion gets the value added to its `vars`, so it reaches the path, the
params and the name. Expansion happens before validation, so every product is
checked exactly as if it had been typed out. The values come from the config,
which is what separates this from a `parent` block (see Child streams), which
expands over records the API returns.

`for_each` takes one variable. Two tiers of freshness means two blocks, which is
also the honest way to write it.

## Child streams

Some data is only reachable one parent at a time: the transcript of a call,
the comments on an issue. A `parent` block makes a stream walk once for each
record of another stream:

```yaml
  - name: transcripts
    source: calls_api
    freshness: 1h
    parent:
      stream: calls             # another stream in this config
      key: $.metaData.id        # JSONPath into each parent record
    request:
      method: post
      path: /v2/calls/transcript
      body:
        filter:
          callIds: ["{{ parent }}"]
    pagination:
      strategy: cursor
      cursor_param: cursor
      cursor_path: $.records.cursor
    records:
      path: $.callTranscripts
      primary_key: $.callId
```

A run reads the parent's records that were written new or changed since the
child's mark, oldest first, and walks the child request once for each, with
`{{ parent }}` (allowed in the path, params and body) set to that record's key.
The mark moves past each parent record in the same transaction as the child
records it produced, so a crash re-walks at most the one in flight. A walk that
gives up ends the run on the record before it, to be retried; a walk cut short
by quarantine moves past it, so one poisoned record does not block the rest. A
run with nothing new is a current stream, not a failed one.

A child stream declares no `records.cursor` - its mark is its place in the
parent's records - and `{{ parent }}` must appear in its request. It runs on its
own `freshness`, independently of the parent: a parent record is picked up by
the first child run after it lands. `siphon test` tries a child request against
the parent's oldest stored record.

## A private base URL

`base_url` accepts `${ENV_VAR}`, so a per-tenant or self-hosted instance URL does
not have to be written into a file that lives in a repo:

```yaml
sources:
  jira:
    base_url: ${JIRA_BASE_URL}
```

Unlike a credential this resolves at load rather than at request time, because
the URL has to parse for the config to validate at all. The cost is that
`siphon validate` needs the variable set - run it under whatever supplies the
rest of the environment. An unset variable is an error naming the variable, never
a silent fallback.

## Pagination strategies

| Strategy | Required | Termination |
|---|---|---|
| `offset` | `page_size`; optional `limit_param`, `offset_param` | short page, or empty page |
| `page` | none; optional `page_param`, `size_param`, `page_size`, `start_page`, `total_pages_path` | short page when `page_size` is set, empty page, or the reported total |
| `cursor` | `cursor_param`, `cursor_path` | cursor absent, null or empty |
| `link_header` | none; optional `rel` (default `next`) | header absent |
| `next_url` | `url_path`; optional `end_path` | URL absent, null or empty; `end_path` true; or the same URL handed back |
| `none` | none | one request |

Cross-cutting on every strategy: `max_pages` (default 10,000), `stop_on_empty`
(default true), `stop_on_seen_key` (default false, and linted - it is wrong for
APIs that update records in place without moving them in sort order).

A next URL that is only a path is resolved against `base_url`. A next URL from
a `Link` header or a `next_url` body field is followed only on
the source's own origin (scheme, host and port of `base_url`). A next URL that
points anywhere else ends the run with an error rather than send the source's
credentials there. `end_path` is for time-based exports that hand out a next
URL on their last page too, so a later run knows where to resume: point it at
the body's end-of-stream flag.

A parameter the strategy sets for itself - or one that `cursor.param` owns - wins
over a `request.params` entry of the same name, and `validate` lints the
duplicate. Sending both would leave the API to choose, and for `offset` the
choice is silently destructive: the API answers with one page size while the
paginator advances by another, so every page skips or repeats records.
