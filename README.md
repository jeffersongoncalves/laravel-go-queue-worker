![Laravel Go Queue Worker](banners/laravel-go-queue-worker.png)

# Laravel Go Queue Worker

[![Release](https://img.shields.io/github/v/release/jeffersongoncalves/laravel-go-queue-worker?style=flat-square)](https://github.com/jeffersongoncalves/laravel-go-queue-worker/releases)
[![Tests](https://img.shields.io/github/actions/workflow/status/jeffersongoncalves/laravel-go-queue-worker/tests.yml?branch=main&label=tests&style=flat-square)](https://github.com/jeffersongoncalves/laravel-go-queue-worker/actions/workflows/tests.yml)
[![License](https://img.shields.io/github/license/jeffersongoncalves/laravel-go-queue-worker?style=flat-square)](LICENSE.md)

A queue hub for [Laravel for Go](https://go.laravel.com). Apps using [laravel-queue-consumer](https://github.com/jeffersongoncalves/laravel-queue-consumer) (PHP), [laravel-go-queue-consumer](https://github.com/jeffersongoncalves/laravel-go-queue-consumer) or laravel-rust-queue-consumer POST their jobs to `POST /<prefix>/jobs` here (HTTPS, `X-Laravel-Queue-Token`). The hub checks that the app's directory sits under `QUEUE_WORKER_ALLOWED_ROOT` and is named after its slug, then queues a `RunEnvironment` job on its own queue. When that job runs, it starts the app once for the job (`php artisan queue-consumer:run ...` for a PHP app, `./<slug> queue:work hub --max-jobs=1` for a Go or Rust one), with a clean environment and a timeout, and retries on failure up to the job's tries.

Go port of [jeffersongoncalves/laravel-queue-worker](https://github.com/jeffersongoncalves/laravel-queue-worker).

> Laravel for Go is in beta (0.x). This module follows it and may break with it until 1.0.

## Installation

```bash
go get github.com/jeffersongoncalves/laravel-go-queue-worker
```

```go
import queueworker "github.com/jeffersongoncalves/laravel-go-queue-worker"

laravel.Options{
	Packages: []laravel.Package{queueworker.New()},
}
```

| Env | Default | |
|---|---|---|
| `QUEUE_WORKER_TOKEN` | | Required: every request sends it as `X-Laravel-Queue-Token` |
| `QUEUE_WORKER_ALLOWED_ROOT` | | App directories must live under it; empty refuses every path |
| `QUEUE_WORKER_QUEUE` | | The hub queue every job joins (default: the app's queue name) |
| `QUEUE_WORKER_REQUIRE_HTTPS` | `true` | `false` only when the transport is already private |
| `QUEUE_WORKER_ROUTE_PREFIX` | `api` | The endpoint is `POST /<prefix>/jobs` |
| `QUEUE_WORKER_DEDUP_WINDOW_HOURS` | `24` | A job id runs once within this window (app cache) |
| `QUEUE_WORKER_PHP_BINARY` | `php` | For PHP apps whose `require.php` isn't in `Config.PHPBinaries` |

Run the hub's own worker (`your-hub queue:work`) on a shared cache store, and deploy the hub outside the allowed root.

## Usage

The endpoint answers `426` over plain HTTP, `403` for a wrong token, `422` for a bad body, path or payload (with a timeout outside 1 to 3540 seconds), and `202 {"id": uuid}` once the job is queued with the request's delay.

The child gets only `PATH` (plus `SystemRoot`, `TEMP`, `TMP`, `HOME`) and, for Go/Rust apps, `QUEUE_CONSUMER_PAYLOAD`, `QUEUE_CONSUMER_QUEUE` and `QUEUE_CONSUMER_ATTEMPTS`: it reads its own `.env`. A non-zero exit fails the attempt with the child's output (truncated to 4000 characters); the payload's `maxTries` sets when it fails for good. A missing app directory deletes the job.

`queueworker.ResolvePath` and `queueworker.ParseMetadata` are exported for other front ends.

## Testing

```bash
go test ./...
```

## License

The MIT License (MIT). See [LICENSE](LICENSE.md).
