// Package queueworker is a queue hub for Laravel for Go.
//
// Apps using laravel-queue-consumer (PHP), laravel-go-queue-consumer or
// laravel-rust-queue-consumer POST their jobs to POST /<prefix>/jobs here (HTTPS,
// X-Laravel-Queue-Token). The hub checks that the app's directory sits under
// QUEUE_WORKER_ALLOWED_ROOT and is named after its slug, then queues a RunEnvironment job on its
// own queue. When that job runs, it starts the app once for the job (`php artisan
// queue-consumer:run ...` for a PHP app, `./<slug> queue:work hub --max-jobs=1` for a Go or Rust
// one), with a clean environment and a timeout, and retries on failure up to the job's tries.
package queueworker

import (
	"bytes"
	"cmp"
	"context"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"time"

	laravel "go.laravel.com"
	"go.laravel.com/cache"
	"go.laravel.com/config"
	"go.laravel.com/queue"
	"go.laravel.com/routing"
	"go.laravel.com/web"
)

const (
	// TimeoutMargin is what the hub job gets on top of the child's timeout.
	TimeoutMargin = time.Minute
	// MaxTimeout is the longest child timeout a payload may declare, in seconds (the hub job's
	// own timeout is one hour).
	MaxTimeout = 3600 - 60
	maxBody    = 8 << 20
	maxOutput  = 4000
)

// Config is the package config, read from QUEUE_WORKER_* env vars.
type Config struct {
	// Token (QUEUE_WORKER_TOKEN): every request must send it as X-Laravel-Queue-Token.
	Token string
	// AllowedRoot (QUEUE_WORKER_ALLOWED_ROOT): app directories must live under it. Empty refuses
	// every path.
	AllowedRoot string
	// Queue (QUEUE_WORKER_QUEUE) is the hub queue every job joins, instead of the app's queue.
	Queue string
	// RequireHTTPS (QUEUE_WORKER_REQUIRE_HTTPS), default true.
	RequireHTTPS bool
	// RoutePrefix (QUEUE_WORKER_ROUTE_PREFIX), default api: the endpoint is POST /<prefix>/jobs.
	RoutePrefix string
	// DedupWindow (QUEUE_WORKER_DEDUP_WINDOW_HOURS, default 24): a job id runs once within it.
	DedupWindow time.Duration
	// PHPBinary (QUEUE_WORKER_PHP_BINARY), default php: for PHP apps whose require.php isn't mapped.
	PHPBinary string
	// PHPBinaries maps a PHP major.minor to a binary, picked from the app's composer.json require.php.
	PHPBinaries map[string]string
}

// DefaultConfig is the config without env vars.
func DefaultConfig() Config {
	return Config{RequireHTTPS: true, RoutePrefix: "api", DedupWindow: 24 * time.Hour, PHPBinary: "php",
		PHPBinaries: map[string]string{"8.1": "/usr/bin/php8.1", "8.2": "/usr/bin/php8.2", "8.3": "/usr/bin/php8.3"}}
}

// Package registers the endpoint and the job.
type Package struct {
	configure []func(cfg *Config)
	config    Config
}

// New returns the package. configure runs after the env vars.
func New(configure ...func(cfg *Config)) *Package {
	p := &Package{configure: configure, config: DefaultConfig()}
	for _, c := range configure {
		c(&p.config)
	}
	return p
}

// Register reads QUEUE_WORKER_*, registers RunEnvironment and POST /<prefix>/jobs (no
// middleware group, named queue-worker.jobs).
func (p *Package) Register(app *laravel.Registrar) error {
	env := app.Env()
	cfg := DefaultConfig()
	cfg.Token = env.String("QUEUE_WORKER_TOKEN", "")
	cfg.AllowedRoot = env.String("QUEUE_WORKER_ALLOWED_ROOT", "")
	cfg.Queue = env.String("QUEUE_WORKER_QUEUE", "")
	cfg.RequireHTTPS = env.Bool("QUEUE_WORKER_REQUIRE_HTTPS", true)
	cfg.RoutePrefix = env.String("QUEUE_WORKER_ROUTE_PREFIX", cfg.RoutePrefix)
	cfg.DedupWindow = time.Duration(env.Int("QUEUE_WORKER_DEDUP_WINDOW_HOURS", 24)) * time.Hour
	cfg.PHPBinary = env.String("QUEUE_WORKER_PHP_BINARY", cfg.PHPBinary)
	for _, c := range p.configure {
		c(&cfg)
	}
	p.config = cfg
	app.Services(p)
	app.Jobs(RunEnvironment{})
	path := "/jobs"
	if prefix := strings.Trim(cfg.RoutePrefix, "/"); prefix != "" {
		path = "/" + prefix + path
	}
	app.Bare(func(route *routing.Router, _ *config.Config) {
		route.Post(path, p.Store).Name("queue-worker.jobs")
	})
	return nil
}

// From resolves the registered service.
func From(ctx context.Context) *Package { return laravel.ServicesOf[*Package](ctx) }

// Runtime is what kind of app a directory holds.
type Runtime string

const (
	// PHP apps have an artisan file and run queue-consumer:run.
	PHP Runtime = "php"
	// Binary apps (Go, Rust) have an executable named after the slug and run
	// queue:work hub --max-jobs=1.
	Binary Runtime = "binary"
)

func isFile(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.Mode().IsRegular()
}

func binaryPath(dir, slug string) string {
	binary := filepath.Join(dir, slug)
	if runtime.GOOS == "windows" && !isFile(binary) {
		return binary + ".exe"
	}
	return binary
}

func realPath(path string) (string, error) {
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	return filepath.EvalSymlinks(abs)
}

// ResolvePath checks an app directory: under the allowed root, named slug, a PHP or binary app,
// and not the hub's own directory. It returns the real path and its runtime, or an error saying
// which check failed.
func ResolvePath(allowedRoot, path, slug string) (string, Runtime, error) {
	if allowedRoot == "" {
		return "", "", errors.New("QUEUE_WORKER_ALLOWED_ROOT is not set. Refusing every path.")
	}
	root, err := realPath(allowedRoot)
	if err != nil {
		return "", "", fmt.Errorf("The allowed root [%s] does not exist.", allowedRoot)
	}
	real, err := realPath(path)
	if err != nil {
		return "", "", fmt.Errorf("Unable to resolve path [%s].", path)
	}
	if rel, err := filepath.Rel(root, real); err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", "", fmt.Errorf("Path [%s] is outside the allowed root.", path)
	}
	if filepath.Base(real) != slug {
		return "", "", fmt.Errorf("Path [%s] does not belong to slug [%s].", path, slug)
	}
	if wd, err := os.Getwd(); err == nil {
		if hub, err := realPath(wd); err == nil && hub == real {
			return "", "", fmt.Errorf("Path [%s] is this hub's own directory. Deploy the hub outside the allowed root.", path)
		}
	}
	switch {
	case isFile(filepath.Join(real, "artisan")):
		return real, PHP, nil
	case isFile(binaryPath(real, slug)):
		return real, Binary, nil
	}
	return "", "", fmt.Errorf("No artisan file or [%s] executable found in [%s].", slug, path)
}

// Metadata is what the hub reads from a payload: PHP payloads carry uuid, displayName, maxTries
// and timeout; Go and Rust payloads carry id and job (tries and timeouts stay with the app's
// worker).
type Metadata struct {
	UUID        string
	DisplayName string
	MaxTries    int
	// Timeout in seconds, default 60.
	Timeout int
}

// ParseMetadata reads a payload's metadata; it fails when the payload isn't a JSON object.
func ParseMetadata(payload string) (Metadata, error) {
	var value map[string]any
	if err := json.Unmarshal([]byte(payload), &value); err != nil || value == nil {
		return Metadata{}, errors.New("The payload is not valid JSON.")
	}
	text := func(keys ...string) string {
		for _, key := range keys {
			switch v := value[key].(type) {
			case string:
				return v
			case float64:
				return strconv.FormatFloat(v, 'f', -1, 64)
			}
		}
		return ""
	}
	m := Metadata{UUID: text("uuid", "id"), DisplayName: text("displayName", "display_name", "job"), MaxTries: 1, Timeout: 60}
	if m.DisplayName == "" {
		m.DisplayName = "unknown"
	}
	if n, ok := value["maxTries"].(float64); ok && n >= 1 {
		m.MaxTries = int(n)
	}
	switch n := value["timeout"].(type) {
	case nil:
	case float64:
		m.Timeout = int(n)
	default:
		m.Timeout = 0
	}
	return m, nil
}

// RunEnvironment runs one app's job in that app.
type RunEnvironment struct {
	Slug, Path, Payload, UUID, DisplayName string
	MaxTries                               int
	// Timeout of the child, in seconds.
	Timeout int
	// OriginalQueue is the app's own queue name, which a released job goes back to.
	OriginalQueue string
}

func (RunEnvironment) JobName() string { return "queue-worker.run-environment" }

// JobOptions: tries are per payload, so the worker's limit is high and Handle fails the job for
// good once the payload's own MaxTries is used up.
func (RunEnvironment) JobOptions() queue.Options {
	return queue.Options{Tries: 255, Timeout: time.Hour}
}

// Handle runs the job once per uuid within the dedup window; a missing app directory deletes it.
func (j RunEnvironment) Handle(ctx context.Context) error {
	attempt := queue.AttemptOf(ctx).Number()
	if attempt <= 1 && j.UUID != "" {
		first, err := cache.Add(ctx, "queue-worker:seen:"+j.UUID, true, From(ctx).config.DedupWindow)
		if err != nil {
			return err
		}
		if !first {
			return nil
		}
	}
	if info, err := os.Stat(j.Path); err != nil || !info.IsDir() {
		return queue.Delete()
	}
	last := attempt >= j.MaxTries
	if err := j.run(ctx, last, attempt); err != nil {
		if last {
			return queue.Fail(err)
		}
		return err
	}
	return nil
}

// Command is the program, arguments and extra environment that run the job in its app.
func (j RunEnvironment) Command(cfg Config, rt Runtime, lastAttempt bool, attempt int) (string, []string, []string) {
	payload := base64.StdEncoding.EncodeToString([]byte(j.Payload))
	if rt == PHP {
		args := []string{"artisan", "queue-consumer:run", "--payload=" + payload, "--queue=" + j.OriginalQueue}
		if lastAttempt {
			args = append(args, "--last-attempt")
		}
		return phpBinary(cfg, j.Path), args, nil
	}
	return binaryPath(j.Path, j.Slug), []string{"queue:work", "hub", "--max-jobs=1"},
		[]string{"QUEUE_CONSUMER_PAYLOAD=" + payload, "QUEUE_CONSUMER_QUEUE=" + j.OriginalQueue,
			"QUEUE_CONSUMER_ATTEMPTS=" + strconv.Itoa(attempt)}
}

func (j RunEnvironment) run(ctx context.Context, lastAttempt bool, attempt int) error {
	rt := Binary
	if isFile(filepath.Join(j.Path, "artisan")) {
		rt = PHP
	}
	program, args, extra := j.Command(From(ctx).config, rt, lastAttempt, attempt)
	ctx, cancel := context.WithTimeout(ctx, time.Duration(max(j.Timeout, 1))*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, program, args...)
	cmd.Dir = j.Path
	// The app reads its own .env; none of the hub's variables leak into it.
	cmd.Env = append(inheritedEnv(), extra...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	err := cmd.Run()
	if ctx.Err() == context.DeadlineExceeded {
		return fmt.Errorf("Child process for environment [%s] timed out after %d seconds", j.Slug, j.Timeout)
	}
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		details := strings.TrimSpace(stderr.String() + "\n" + stdout.String())
		return fmt.Errorf("Child process for environment [%s] exited with code [%d]: %s", j.Slug, exit.ExitCode(), truncate(details))
	}
	if err != nil {
		return fmt.Errorf("Unable to start [%s] for environment [%s]: %w", program, j.Slug, err)
	}
	return nil
}

// inheritedEnv is all a child inherits: PATH, and on Windows what processes need to start.
func inheritedEnv() []string {
	var env []string
	for _, key := range []string{"PATH", "SystemRoot", "TEMP", "TMP", "HOME"} {
		if v, ok := os.LookupEnv(key); ok {
			env = append(env, key+"="+v)
		}
	}
	return env
}

var phpVersion = regexp.MustCompile(`(\d+)\.(\d+)`)

// ponytail: first major.minor in require.php, like the PHP hub; unmapped → PHPBinary.
func phpBinary(cfg Config, dir string) string {
	var composer struct {
		Require map[string]string `json:"require"`
	}
	if b, err := os.ReadFile(filepath.Join(dir, "composer.json")); err == nil && json.Unmarshal(b, &composer) == nil {
		if m := phpVersion.FindStringSubmatch(composer.Require["php"]); m != nil {
			if binary, ok := cfg.PHPBinaries[m[1]+"."+m[2]]; ok {
				return binary
			}
		}
	}
	return cfg.PHPBinary
}

func truncate(output string) string {
	runes := []rune(output)
	if len(runes) <= maxOutput {
		return output
	}
	const marker = "\n[... truncated ...]\n"
	half := (maxOutput - len(marker)) / 2
	return string(runes[:half]) + marker + string(runes[len(runes)-half:])
}

func invalid(field, message string) *web.Response {
	return web.JSON(map[string]any{"message": message, "errors": map[string][]string{field: {message}}}).
		WithStatus(http.StatusUnprocessableEntity)
}

// Store is POST /<prefix>/jobs: 426 over plain HTTP (unless QUEUE_WORKER_REQUIRE_HTTPS=false),
// 500 without QUEUE_WORKER_TOKEN, 403 for a wrong token, 422 for a bad body, path or payload,
// 202 {"id": uuid} once the job is queued.
func (p *Package) Store(r *web.Request) *web.Response {
	cfg := p.config
	if cfg.RequireHTTPS && !r.IsSecure() {
		return web.Fail(web.Errorf(http.StatusUpgradeRequired, "This endpoint requires HTTPS. Set QUEUE_WORKER_REQUIRE_HTTPS=false only when the transport is already private."))
	}
	if cfg.Token == "" {
		return web.Fail(web.Errorf(http.StatusInternalServerError, "QUEUE_WORKER_TOKEN is not set. Refusing every request."))
	}
	if subtle.ConstantTimeCompare([]byte(cfg.Token), []byte(r.Header.Get("X-Laravel-Queue-Token"))) != 1 {
		return web.Fail(web.Errorf(http.StatusForbidden, "Invalid or missing X-Laravel-Queue-Token header."))
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, maxBody))
	if err != nil {
		return web.Fail(err)
	}
	var data struct {
		Slug    string `json:"slug"`
		Path    string `json:"path"`
		Queue   string `json:"queue"`
		Delay   int64  `json:"delay"`
		Payload string `json:"payload"`
	}
	if json.Unmarshal(raw, &data) != nil {
		return invalid("payload", "The request body must be a JSON object.")
	}
	for _, field := range []struct{ name, value string }{{"slug", data.Slug}, {"path", data.Path}, {"payload", data.Payload}} {
		if field.value == "" {
			return invalid(field.name, "The "+field.name+" field is required.")
		}
	}
	if data.Delay < 0 {
		return invalid("delay", "The delay field must be at least 0.")
	}
	if _, _, err := ResolvePath(cfg.AllowedRoot, data.Path, data.Slug); err != nil {
		return invalid("path", err.Error())
	}
	meta, err := ParseMetadata(data.Payload)
	if err != nil {
		return invalid("payload", err.Error())
	}
	if meta.Timeout < 1 || meta.Timeout > MaxTimeout {
		return invalid("payload", fmt.Sprintf("The payload timeout must be between 1 and %d seconds.", MaxTimeout))
	}
	original := cmp.Or(data.Queue, "default")
	_, err = queue.OnQueue(cmp.Or(cfg.Queue, original)).Delay(time.Duration(data.Delay)*time.Second).Dispatch(r, RunEnvironment{
		Slug: data.Slug, Path: data.Path, Payload: data.Payload, UUID: meta.UUID, DisplayName: meta.DisplayName,
		MaxTries: meta.MaxTries, Timeout: meta.Timeout, OriginalQueue: original})
	if err != nil {
		return web.Fail(err)
	}
	return web.JSON(map[string]string{"id": meta.UUID}).WithStatus(http.StatusAccepted)
}
