package queueworker_test

import (
	"encoding/json"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	laravel "go.laravel.com"
	"go.laravel.com/laraveltest"
	"go.laravel.com/queue"
	"go.laravel.com/queuetest"

	"github.com/jeffersongoncalves/laravel-go-queue-worker"
)

// TestMain doubles as the child app: copied into an app directory and started by the hub, it
// writes what it got to out.txt.
func TestMain(m *testing.M) {
	if payload, ok := os.LookupEnv("QUEUE_CONSUMER_PAYLOAD"); ok {
		line := strings.Join(os.Args[1:], " ") + "|" + os.Getenv("QUEUE_CONSUMER_QUEUE") + "|" +
			os.Getenv("QUEUE_CONSUMER_ATTEMPTS") + "|" + payload + "|" + os.Getenv("QUEUE_WORKER_TOKEN")
		if err := os.WriteFile("out.txt", []byte(line), 0o644); err != nil {
			os.Exit(2)
		}
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func root(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	for _, dir := range []string{"shop", "empty"} {
		if err := os.MkdirAll(filepath.Join(root, dir), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(root, "shop", "artisan"), []byte("<?php"), 0o644); err != nil {
		t.Fatal(err)
	}
	return root
}

func newClient(t *testing.T, root, https string) *laraveltest.Client {
	t.Helper()
	return laraveltest.New(t, laravel.Options{Packages: []laravel.Package{queueworker.New()}},
		laraveltest.Env(map[string]string{"QUEUE_WORKER_TOKEN": "secret", "QUEUE_WORKER_ALLOWED_ROOT": root,
			"QUEUE_WORKER_QUEUE": "hub", "QUEUE_WORKER_REQUIRE_HTTPS": https, "CACHE_STORE": "memory"}))
}

func TestValidatesPaths(t *testing.T) {
	root := root(t)
	shop := filepath.Join(root, "shop")
	if _, rt, err := queueworker.ResolvePath(root, shop, "shop"); err != nil || rt != queueworker.PHP {
		t.Errorf("shop = %v, %v", rt, err)
	}
	for _, c := range []struct{ root, path, slug, want string }{
		{"", shop, "shop", "not set"},
		{root, shop, "other", "slug"},
		{root, filepath.Join(root, "empty"), "empty", "No artisan"},
		{shop, os.TempDir(), "x", "outside"},
		{root, root, filepath.Base(root), "outside"},
		{root, filepath.Join(root, "nope"), "nope", "Unable to resolve"},
	} {
		if _, _, err := queueworker.ResolvePath(c.root, c.path, c.slug); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: err = %v, want %q", c.path, err, c.want)
		}
	}
}

func TestReadsPayloads(t *testing.T) {
	php, err := queueworker.ParseMetadata(`{"uuid":"u1","displayName":"App\\Jobs\\Send","maxTries":3,"timeout":120}`)
	if err != nil || php != (queueworker.Metadata{UUID: "u1", DisplayName: `App\Jobs\Send`, MaxTries: 3, Timeout: 120}) {
		t.Errorf("php = %+v, %v", php, err)
	}
	app, err := queueworker.ParseMetadata(`{"id":"r1","job":"invoices.send","timeout":null}`)
	if err != nil || app != (queueworker.Metadata{UUID: "r1", DisplayName: "invoices.send", MaxTries: 1, Timeout: 60}) {
		t.Errorf("app = %+v, %v", app, err)
	}
	for _, bad := range []string{"nope", "[1]", "null"} {
		if _, err := queueworker.ParseMetadata(bad); err == nil {
			t.Errorf("%s: want an error", bad)
		}
	}
}

func post(client *laraveltest.Client, url, token string, body any) (int, string) {
	b, _ := json.Marshal(body)
	req := httptest.NewRequest("POST", url, strings.NewReader(string(b)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Laravel-Queue-Token", token)
	res := client.Do(req)
	return res.Status, res.Body
}

func TestQueuesJobsFromAuthorizedApps(t *testing.T) {
	root := root(t)
	client := newClient(t, root, "false")
	queued := queuetest.New(client)
	shop := filepath.Join(root, "shop")
	body := func(payload string) map[string]any {
		return map[string]any{"slug": "shop", "path": shop, "queue": "emails", "delay": 5, "payload": payload}
	}

	if status, _ := post(client, "/api/jobs", "wrong", body(`{"uuid":"a"}`)); status != 403 {
		t.Errorf("wrong token = %d", status)
	}
	if status, _ := post(client, "/api/jobs", "secret", map[string]any{"slug": "shop", "path": "/etc", "payload": "{}"}); status != 422 {
		t.Errorf("bad path = %d", status)
	}
	if status, _ := post(client, "/api/jobs", "secret", body(`{"uuid":"a","timeout":0}`)); status != 422 {
		t.Errorf("bad timeout = %d", status)
	}
	status, text := post(client, "/api/jobs", "secret", body(`{"uuid":"job-1","displayName":"SendInvoice","maxTries":3,"timeout":90}`))
	if status != 202 || strings.TrimSpace(text) != `{"id":"job-1"}` {
		t.Errorf("store = %d %s", status, text)
	}
	queued.AssertPushed(func(job queuetest.Job[queueworker.RunEnvironment]) bool {
		return job.Queue == "hub" && job.Delay.Seconds() == 5 && job.Job.OriginalQueue == "emails" &&
			job.Job.MaxTries == 3 && job.Job.Timeout == 90 && job.Job.DisplayName == "SendInvoice"
	})
}

func TestRequiresHTTPS(t *testing.T) {
	client := newClient(t, root(t), "true")
	if status, _ := post(client, "/api/jobs", "secret", map[string]any{}); status != 426 {
		t.Errorf("status = %d", status)
	}
}

func TestRunsAnAppWithTheJobInItsEnvironment(t *testing.T) {
	root := root(t)
	dir := filepath.Join(root, "billing")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	name := "billing"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	in, err := os.Open(self)
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	out, err := os.OpenFile(filepath.Join(dir, name), os.O_CREATE|os.O_WRONLY, 0o755)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(out, in); err != nil {
		t.Fatal(err)
	}
	out.Close()

	t.Setenv("QUEUE_WORKER_TOKEN", "leak")
	client := newClient(t, root, "false")
	err = queue.DispatchSync(client.Context(), queueworker.RunEnvironment{Slug: "billing", Path: dir, Payload: "{}",
		UUID: "run-1", DisplayName: "x", MaxTries: 1, Timeout: 30, OriginalQueue: "emails"})
	if err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(dir, "out.txt"))
	if err != nil || string(got) != "queue:work hub --max-jobs=1|emails|1|e30=|" {
		t.Errorf("out = %q, %v", got, err)
	}
}
