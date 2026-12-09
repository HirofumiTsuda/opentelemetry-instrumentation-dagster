<div align="center">

# opentelemetry-instrumentation-dagster

### OpenTelemetry tracing and observability for your Dagster pipelines, without changing a line of them.

[![PyPI](https://img.shields.io/pypi/v/opentelemetry-instrumentation-dagster)](https://pypi.org/project/opentelemetry-instrumentation-dagster/)
[![Downloads](https://img.shields.io/pypi/dm/opentelemetry-instrumentation-dagster)](https://pypi.org/project/opentelemetry-instrumentation-dagster/)
[![Python versions](https://img.shields.io/pypi/pyversions/opentelemetry-instrumentation-dagster)](https://pypi.org/project/opentelemetry-instrumentation-dagster/)
[![Release](https://img.shields.io/github/v/release/HirofumiTsuda/opentelemetry-instrumentation-dagster)](https://github.com/HirofumiTsuda/opentelemetry-instrumentation-dagster/releases)
[![Stars](https://img.shields.io/github/stars/HirofumiTsuda/opentelemetry-instrumentation-dagster?style=flat)](https://github.com/HirofumiTsuda/opentelemetry-instrumentation-dagster/stargazers)

[![CI](https://github.com/HirofumiTsuda/opentelemetry-instrumentation-dagster/actions/workflows/ci.yml/badge.svg)](https://github.com/HirofumiTsuda/opentelemetry-instrumentation-dagster/actions/workflows/ci.yml)
[![CodeQL](https://github.com/HirofumiTsuda/opentelemetry-instrumentation-dagster/actions/workflows/codeql.yml/badge.svg)](https://github.com/HirofumiTsuda/opentelemetry-instrumentation-dagster/actions/workflows/codeql.yml)
[![Ruff](https://img.shields.io/endpoint?url=https://raw.githubusercontent.com/astral-sh/ruff/main/assets/badge/v2.json)](https://github.com/astral-sh/ruff)
[![Typed](https://img.shields.io/badge/typing-py.typed-2a6db2)](https://peps.python.org/pep-0561/)
[![Last commit](https://img.shields.io/github/last-commit/HirofumiTsuda/opentelemetry-instrumentation-dagster)](https://github.com/HirofumiTsuda/opentelemetry-instrumentation-dagster/commits/main)
[![License: MIT](https://img.shields.io/github/license/HirofumiTsuda/opentelemetry-instrumentation-dagster)](LICENSE)

[![Dagster](https://img.shields.io/badge/dagster-%E2%89%A5%201.10-5B5BD6)](https://dagster.io/)
[![OpenTelemetry](https://img.shields.io/badge/OpenTelemetry-OTLP-425CC7)](https://opentelemetry.io/)

**[Quick start](#quick-start)** · **[What you get](#what-you-get)** · **[How it works](#how-it-works)** · **[Kubernetes](#multiprocessk8s_job_executor)** · **[Design notes](docs/design.md)**

<br>

![Jaeger: a cursor opens the trace of a Dagster job, then one step, then its references](https://raw.githubusercontent.com/HirofumiTsuda/opentelemetry-instrumentation-dagster/main/docs/images/trace-cursor.gif)

<sub>A pipeline with no `dagster_otel` and no `opentelemetry` import ([`examples/daily_pipeline.py`](examples/daily_pipeline.py)), opened in Jaeger: the run on top, a step under it with its Dagster attributes, and the links to the steps it depends on.</sub>

</div>

<br>

## One prefix, every step traced

```diff
- dagster dev -f definitions.py
+ opentelemetry-instrument dagster dev -f definitions.py
```

Install the package, set `OTEL_EXPORTER_OTLP_ENDPOINT`, and put the `opentelemetry-instrument` launcher in front of the command you already run. Every `@op`, `@asset`, `@multi_asset`, `@asset_check` and `@dbt_assets` gets a span. **No `@traced()` decorators, no imports, and `definitions.py` is not touched.**

## What you get

| | |
| --- | --- |
| 🌳 **A span for the run** | `run <job name>` on top, every step under it. A step's dependencies are span links, so a run with several roots or a fan-in reads like any other. [Details](#one-span-for-the-whole-run) |
| 🔗 **One trace per run** | Across processes and across Kubernetes Pods. Steps in a Pod need the instrumentation baked into their image, see [Kubernetes](#multiprocessk8s_job_executor). |
| 🏷️ **Dagster's identity on every span** | `dagster.run_id`, `dagster.job_name`, `dagster.step_key`, `dagster.retry_number`, and the asset keys. Names follow the node Dagster runs, such as `warehouse__customers`. |
| 🧱 **dbt, node by node** | `@dbt_assets` gets a child span per dbt node and per dbt test, with the duration dbt itself measured. |
| 📝 **Logs that find their span** | Lines written through `context.log` carry the span's `trace_id` and `span_id`, for a logger that reads them. |
| 🔌 **Any OTLP backend** | Exports OTLP, configured with the standard `OTEL_*` variables. Checked against Jaeger. |

The shape of a trace, for a job where `merge` needs both `root_a` and `root_b`:

```mermaid
graph TD
    run["run my_job"] --> root_a
    run --> root_b
    run --> merge
    root_a -.->|link| merge
    root_b -.->|link| merge
```

## The family

| Project | Does |
| --- | --- |
| **opentelemetry-instrumentation-dagster** (this one) | Traces, zero code: applies `dagster-otel` to your decorators for you. |
| [`dagster-otel`](https://github.com/HirofumiTsuda/dagster-otel) | The tracing itself, with an explicit `@traced()` decorator for people who want to see it in their code. This package is built on it. See [docs/design.md](docs/design.md) for why they are two packages. |
| [`dagster-prometheus-exporter`](https://github.com/HirofumiTsuda/dagster-prometheus-exporter) | Metrics: run counts and durations, schedules and sensors, asset status. It polls Dagster's GraphQL API, so it needs no change to your pipeline either. |
| [`dagster-access-gate`](https://github.com/HirofumiTsuda/dagster-access-gate) | Who did what: an audit log and role-based access control for Dagster OSS, as a reverse proxy in front of `dagster-webserver`. The user comes from your SSO login (JWT/OIDC), and Dagster is not changed. |

## Table of Contents

- [What you get](#what-you-get)
- [Installation](#installation)
- [Quick Start](#quick-start)
- [Usage](#usage)
- [How it works](#how-it-works)
- [What's covered](#whats-covered)
- [One span for the whole run](#one-span-for-the-whole-run)
- [When it does not apply](#when-it-does-not-apply)
- [Configuration](#configuration)
- [`multiprocess`/`k8s_job_executor`](#multiprocessk8s_job_executor)
- [Compatibility](#compatibility)
- [Why a separate package](#why-a-separate-package)
- [Contributing](#contributing)
- [Roadmap](#roadmap)
- [License](#license)

## Installation

```sh
pip install opentelemetry-instrumentation-dagster
```

## Quick Start

`docker compose up -d` brings up a local Jaeger (no other setup) so you can
see a real trace land within a couple of minutes.
[`examples/definitions.py`](examples/definitions.py) is a plain Dagster job
and asset -- zero `@traced()` calls, zero `dagster_otel`/`opentelemetry`
imports, nothing at all:

```sh
git clone https://github.com/HirofumiTsuda/opentelemetry-instrumentation-dagster
cd opentelemetry-instrumentation-dagster
docker compose up -d

pip install opentelemetry-instrumentation-dagster
OTEL_SERVICE_NAME=quickstart \
OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317 \
opentelemetry-instrument dagster asset materialize -f examples/definitions.py --select example_asset
```

Open http://localhost:16686 (Jaeger's UI), select the `quickstart` service,
and there's the span -- `example_asset`, from a file that never imported
this package or `dagster-otel` at all.

Teardown: `docker compose down`.

For `@dbt_assets` specifically, [`examples/dbt_workspace/definitions.py`](examples/dbt_workspace/definitions.py)
runs the same zero-code approach against a real dbt project
([`examples/jaffle_shop/`](examples/jaffle_shop/)) instead of a hand-written
toy asset -- see [docs/design.md](docs/design.md) for the full verification
writeup (per-dbt-node child spans, `name=` support, and a gotcha in
generating the manifest from the wrong directory).

## Usage

Same idea against your own pipeline: run your usual Dagster command through
the `opentelemetry-instrument` launcher instead of running it directly.

```sh
OTEL_SERVICE_NAME=my_pipeline \
OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317 \
opentelemetry-instrument dagster dev -f definitions.py
```

That's the entire setup. Every `@op`/`@asset`/`@multi_asset`/`@asset_check`/
`@dbt_assets` in `definitions.py` gets a span automatically, with no
decorator, no import, no change to the file at all:

```python
from dagster import asset, job, op

@op
def upstream_op(context) -> int:
    return 1

@op
def downstream_op(context, x: int) -> int:
    return x + 1

@asset
def my_asset(context) -> None:
    ...

@job
def my_job():
    downstream_op(upstream_op())
```

A run of `my_job` is one trace: a `run my_job` span, with `upstream_op` and `downstream_op` under it, and `downstream_op` linked to `upstream_op`. See [One span for the whole run](#one-span-for-the-whole-run).

The launcher works the same way in front of `dagster job execute`,
`dagster-webserver`, `dagster-daemon`, or any other Dagster entry point --
it's a drop-in prefix, not something specific to `dagster dev`.

## How it works

1. `opentelemetry-instrument` starts Python and calls `instrument()` before any of your code is imported. It finds this package through the standard `opentelemetry_instrumentor` entry point.
2. `instrument()` wraps Dagster's own decorators (`dagster.op`, `dagster.asset`, `dagster.multi_asset`, `dagster.asset_check` and a few more) with [wrapt](https://wrapt.readthedocs.io/).
3. When your `definitions.py` is imported, each decorator call goes through that wrapper first. The wrapper applies [`dagster_otel.traced()`](https://github.com/HirofumiTsuda/dagster-otel) to your compute function, then hands it to Dagster as usual.
4. Dagster builds your ops and assets from the traced functions. Your files are unchanged, and the only parts of Dagster that are wrapped are those decorator factories.
5. `instrument()` also replaces `JobDefinition.executor_def`, the one place Dagster reads a job's executor from, so each job runs under [`dagster_otel.traced_executor()`](https://github.com/HirofumiTsuda/dagster-otel#one-span-for-the-whole-run-optional) wrapped around its own executor. That gives each run [a span of its own](#one-span-for-the-whole-run), without `traced_executor` appearing in your files either.

`@dbt_assets` needs no patch of its own. It calls `dagster.multi_asset` internally, and the wrapper recognizes that call and uses `dagster_otel.dbt.traced_dbt()` for it. See [docs/design.md](docs/design.md) for how.

## What's covered

| Decorator | Status |
| --- | --- |
| `@op` | ✅ Patched -- bare and `@op(name=...)` forms |
| `@asset` | ✅ Patched -- bare and `@asset(name=...)`/`key=`/`key_prefix=` forms |
| `@multi_asset` | ✅ Patched |
| `@asset_check` | ✅ Patched. The span is named `<asset>_<check>`, like the step in Dagster's UI. |
| `@multi_asset_check` | ✅ Patched -- one span for the step, with every check it evaluates in `dagster.asset_check_keys` |
| `@observable_source_asset` | ✅ Patched -- bare and parameterized forms; the span covers the observation function when an observation job runs it |
| `@multi_observable_source_asset` | ✅ Patched |
| `@dbt_assets` (`dagster_dbt`) | ✅ Patched. One span for the step, plus a child span per dbt node and per dbt test, as with a manual `@traced_dbt()`. |
| `@graph_asset` / `@graph_multi_asset` | ⬜ Not patched on purpose. The function only composes ops and never runs as a step. The ops it composes are traced, and under the [run span](#one-span-for-the-whole-run) the graph gets a span of its own, from `dagster-otel` 0.8.0. |

Across all of the above:

- **Span names** follow the node name Dagster actually runs, not the Python function's name. That covers `name=`, `key=`/`key_prefix=` (e.g. `warehouse__customers` for an asset-factory output), `@multi_asset(name=...)`, and `.alias()`.
- **Compute functions without a `context` parameter** (`@asset def x(): ...`) and **`async def` functions** (coroutines and async generators) are traced like any other.
- **A function you already decorated with `@traced()`/`@traced_dbt()`** isn't wrapped a second time. Your own decorator, and its span name, win. That is also how to add attributes of your own: `@traced(attributes=lambda context: {...})` ([dagster-otel#39](https://github.com/HirofumiTsuda/dagster-otel/issues/39)).
- **A partitioned step** carries `dagster.partition_key` (one `dagster.partition_key.<dimension>` per dimension for a multi-dimensional key, `dagster.partition_key_range` for a run over several partitions at once), with nothing for you to add ([dagster-otel#36](https://github.com/HirofumiTsuda/dagster-otel/issues/36)).

All of this comes from `dagster-otel >= 0.8.0`, which this package requires.

## One span for the whole run

Every run gets a root span named `run <job name>` (`run <asset keys>` for an implicit asset job), and every traced step is its child. What a step depends on is a span `Link`, so a run with several roots or a fan-in reads the same as any other. Nothing in your files changes: `instrument()` does what `Definitions(executor=traced_executor(...))` would, for every job, including a job that sets its own `executor_def`.

```
run customers                      <- the run, from its start to its end
├── raw_customers                  <- a step; links to what it depends on
└── customers
```

A `@graph_asset`, and each `@graph` inside it, gets a span between the run and its ops, so the trace reads `run -> graph asset -> inner graph -> op`. Each instance of a dynamically mapped graph gets its own (`graph my_graph[a]`). A step links only to upstream steps that are traced, which here is all of them:

```
run my_job
├── graph my_graph_asset
│   ├── extract
│   └── transform                  <- links to extract
└── downstream                     <- links to transform
```

- **Every process of the run has to be instrumented.** The run worker emits the run span, and each step looks at its own job definition to see that the run has one. Under `opentelemetry-instrument` and a baked-in `sitecustomize`, as above, they all are. Under `K8sRunLauncher` the run pod needs the instrumentation and the `OTEL_*` variables too, not only the step pods.
- **A step in a process that is not instrumented** is not traced at all, as before. A run worker that is not instrumented gives a run with no run span.
- **An executor you already wrapped** in `traced_executor()` is used as it is, not wrapped twice.
- **`execute_in_process()`** runs also get a run span now, since they go through the same property.
- **To turn it off**, set `OTEL_PYTHON_DAGSTER_RUN_SPAN=false`, or call `instrument(run_span=False)`. The keyword wins over the variable. Traces then have no run span, and a step is the child of its upstream step.
- **If the run worker dies** (OOM, node loss), the run span is never exported. The steps' spans are.

## When it does not apply

- **`dagster_dbt` was imported before `instrument()` ran.** `@dbt_assets` is then not traced, because `dagster_dbt` already holds a reference to the unpatched `multi_asset`. `instrument()` warns when it sees this. Start through `opentelemetry-instrument`, or call `instrument()` before importing `dagster_dbt`.
- **`k8s_job_executor`.** Each step is a new Pod, so the launcher prefix cannot reach it. Bake the instrumentation into the image, see [below](#using-this-with-k8s_job_executor).
- **A process of the run that is not instrumented.** The run span is emitted by the run worker and each step reads its own job definition, so all of them need the instrumentation, see [One span for the whole run](#one-span-for-the-whole-run).
- **You already have a `TracerProvider`.** A run with several independent root steps is split across traces unless that provider uses `dagster-otel`'s ID generator, see [Your own `TracerProvider`](#your-own-tracerprovider).
- **`@graph_asset`.** Its own function is not patched, see the table above; the graph's span comes from the run span, so `run_span=False` takes it away too.
- **`OTEL_EXPORTER_OTLP_ENDPOINT` is not set.** Spans are created but not sent anywhere, so nothing shows up in your backend.

## Configuration

Same standard OTel environment variables `dagster-otel` itself reads --
nothing this package adds on top:

| Variable | Purpose |
| --- | --- |
| `OTEL_SERVICE_NAME` | Names your service in the trace backend. |
| `OTEL_EXPORTER_OTLP_ENDPOINT` (or `..._TRACES_ENDPOINT`) | Where to send spans (e.g. `http://localhost:4317`). Required -- without one of these set, no real exporter is attached at all. |
| `OTEL_EXPORTER_OTLP_TRACES_PROTOCOL` / `..._PROTOCOL` | Transport to export over: `grpc` (default) or `http/protobuf`. |
| `OTEL_PYTHON_DAGSTER_RUN_SPAN` | `false` turns off the [run span](#one-span-for-the-whole-run). Defaults to on. |
| `OTEL_SDK_DISABLED` | Set to `true` to turn tracing off. Your functions run as they are: no spans, no run tags, no run-storage lookups (`dagster-otel` 0.5.2 and later). |

See [`dagster-otel`'s own README](https://github.com/HirofumiTsuda/dagster-otel#configuration)
for the full list and what each one actually does underneath -- this package
doesn't wrap or reinterpret any of it, just triggers the same `traced()`
that reads these itself.

### Your own `TracerProvider`

Under `opentelemetry-instrument`, the SDK builds the provider from the variables above, and
nothing more is needed except one thing. A run with several independent root steps stays in
one trace only if that provider uses `dagster-otel`'s ID generator. Select it by name:

```sh
OTEL_PYTHON_ID_GENERATOR=dagster_otel opentelemetry-instrument dagster ...
```

If you call `instrument()` yourself, pass the provider you want the spans sent to. It is the
standard `tracer_provider` argument, and nothing is installed globally:

```python
DagsterInstrumentor().instrument(tracer_provider=my_provider)
```

Build `my_provider` with `id_generator=dagster_otel.DeterministicRunIdGenerator()`, or
`dagster-otel` logs a warning that a run can be split across traces. The provider stays set
after `uninstrument()`: functions that were already wrapped keep sending to it.

## `multiprocess`/`k8s_job_executor`

Each step in a `multiprocess`-executed run runs in its own, freshly spawned
Python interpreter -- the `opentelemetry-instrument` launcher above already
handles this correctly (verified against a real run, see
[docs/design.md](docs/design.md)), no extra setup needed.

`k8s_job_executor` is different: each step becomes a genuinely separate
Kubernetes Pod, and the launcher's usual mechanism can't propagate into a
brand new container the way it does into a spawned OS subprocess. This
needs the instrumentation baked into the container image itself instead --
no `opentelemetry-instrument` prefix anywhere, because nothing in your own
config controls the command `k8s_job_executor` constructs internally for
each step Pod.

### Using this with `k8s_job_executor`

In your own Dockerfile, after installing this package, copy
`opentelemetry-instrumentation`'s real `sitecustomize.py` into your venv's
site-packages root:

```dockerfile
RUN site_packages="$(python -c 'import sysconfig; print(sysconfig.get_paths()["purelib"])')" && \
    cp "$site_packages/opentelemetry/instrumentation/auto_instrumentation/sitecustomize.py" \
       "$site_packages/sitecustomize.py"
```

Python auto-imports any module literally named `sitecustomize` found
directly in site-packages at interpreter startup -- so this alone is
enough, in every container built from that image, including every step Pod
`k8s_job_executor` launches from it. No `PYTHONPATH`, no `.pth` file, no
launcher prefix anywhere in your run config or Dockerfile `CMD`.

(If your build process makes a `sysconfig`-based path awkward -- e.g. a
venv at a path you already know ahead of time -- `find /path/to/venv
-maxdepth 4 -type d -name site-packages` works just as well. Setting
`PYTHONPATH` explicitly via `k8s_job_executor`'s `env_vars` run config is
an alternative to copying the file at all, if that fits your deployment
better.)

The run itself needs the same set-up. With `K8sRunLauncher`, the run worker is a Pod of its own, and it emits the run span, so it takes the same image and the `OTEL_*` variables, not only the step Pods. Without them the steps are traced and the run has no run span.

[`dev/kubernetes/`](dev/kubernetes/) is a complete, real-cluster-verified
example of this exact pattern (`Dockerfile`, `kind` manifests, RBAC) --
written as this project's own verification harness, not a
copy-paste-ready deployment template, but the Dockerfile's approach is the
same one described above. See [docs/design.md](docs/design.md) for the
full reasoning and the negative-control verification.

## Compatibility

Depends on [`dagster-otel`](https://github.com/HirofumiTsuda/dagster-otel)
`>= 0.8.0` and `dagster >= 1.10`, the same Dagster floor as that project
([dagster-otel#86](https://github.com/HirofumiTsuda/dagster-otel/issues/86)).
CI runs the test suite against both the locked Dagster version and the newest
1.10 patch, with its matching `dagster-dbt`. If you hit an incompatibility, [open an issue](https://github.com/HirofumiTsuda/opentelemetry-instrumentation-dagster/issues/new).

## Why a separate package

`dagster-otel`'s whole pitch is tracing *without* monkeypatching Dagster
internals and *without* taking ownership of your op/asset definitions away
from you. Auto-instrumentation is the opposite trade: zero code changes, in
exchange for some framework patching and losing that per-function
visibility. Both are legitimate, but they're different products for
different people -- same split the OpenTelemetry Python ecosystem itself
uses (`opentelemetry-instrumentation-flask`, `-django`, etc. are all
separate packages from the manual API/SDK). See
[docs/design.md](docs/design.md) for the full reasoning.

## Contributing

Issues and PRs welcome -- [open an issue](https://github.com/HirofumiTsuda/opentelemetry-instrumentation-dagster/issues/new)
for bugs, missing coverage, or a backend that doesn't work as expected.

## Roadmap

- [x] `@op`/`@asset`/`@multi_asset` patched, verified against real Dagster
      execution across `multiprocess` and `k8s_job_executor`, both exported
      to a real Jaeger
- [x] `@asset_check` patched (see [What's covered](#whats-covered))
- [x] `@dbt_assets` covered for free -- it calls `multi_asset` internally
- [x] `opentelemetry_instrumentor` entry point resolution verified
- [x] Warn when `dagster_dbt` is already imported before `instrument()` runs
- [x] Verify `@dbt_assets` end-to-end against a real dbt project ([#6](https://github.com/HirofumiTsuda/opentelemetry-instrumentation-dagster/issues/6), [#28](https://github.com/HirofumiTsuda/opentelemetry-instrumentation-dagster/issues/28))
- [x] Dispatch `@dbt_assets` calls to `traced_dbt()` for per-dbt-node span granularity ([#14](https://github.com/HirofumiTsuda/opentelemetry-instrumentation-dagster/issues/14))
- [x] Test that exceptions propagate correctly through the patched decorator ([#11](https://github.com/HirofumiTsuda/opentelemetry-instrumentation-dagster/issues/11))
- [x] A span for each run, by swapping every job's executor for `dagster-otel`'s `traced_executor()` ([#59](https://github.com/HirofumiTsuda/opentelemetry-instrumentation-dagster/issues/59))
- [ ] Combined demo: `dagster-prometheus-exporter` metrics + zero-code traces, through Grafana Tempo ([#24](https://github.com/HirofumiTsuda/opentelemetry-instrumentation-dagster/issues/24))
- [ ] Test the parameterized-decorator-without-name dispatch branch ([#10](https://github.com/HirofumiTsuda/opentelemetry-instrumentation-dagster/issues/10))
- [ ] Test `uninstrument()` for `@asset`/`@multi_asset`, not just `@op` ([#9](https://github.com/HirofumiTsuda/opentelemetry-instrumentation-dagster/issues/9))

## License

MIT
