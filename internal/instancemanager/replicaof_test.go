package instancemanager

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/MrPickle311/redis-operator/internal/imapi"
)

func TestEpochGuardRejectsAnOlderEpoch(t *testing.T) {
	path := filepath.Join(t.TempDir(), ".operator", "epoch")
	guard := &epochGuard{path: path, uid: testUID}
	ran := 0
	command := func() error { ran++; return nil }

	for _, epoch := range []int64{2, 2, 3} {
		if err := guard.run(epoch, command); err != nil {
			t.Fatalf("run(%d) error = %v", epoch, err)
		}
	}
	if err := guard.run(2, command); !errors.Is(err, errStaleEpoch) {
		t.Fatalf("run(2) after epoch 3: error = %v, want errStaleEpoch", err)
	}
	if ran != 3 {
		t.Errorf("command ran %d times, want 3: never for the stale epoch", ran)
	}

	// A restarted Instance Manager reads the epoch back from the PVC.
	if err := (&epochGuard{path: path, uid: testUID}).run(2, command); !errors.Is(err, errStaleEpoch) {
		t.Errorf("run(2) after a restart: error = %v, want errStaleEpoch", err)
	}
}

// testUID is the UID of the RedisInstance of the tests.
const testUID = "db"

func TestEpochGuardIgnoresTheEpochOfAnotherInstance(t *testing.T) {
	path := filepath.Join(t.TempDir(), "epoch")
	if err := writeEpoch(path, 5, "restored-from"); err != nil {
		t.Fatal(err)
	}
	guard := &epochGuard{path: path, uid: testUID}
	if err := guard.run(1, func() error { return nil }); err != nil {
		t.Fatalf("run(1) on the data of another instance: error = %v, want it to run", err)
	}
	if err := guard.run(0, func() error { return nil }); !errors.Is(err, errStaleEpoch) {
		t.Errorf("run(0) after epoch 1: error = %v, want errStaleEpoch: the epoch is now of this instance", err)
	}
}

func TestEpochGuardWaitsForTheInstance(t *testing.T) {
	err := (&epochGuard{path: filepath.Join(t.TempDir(), "epoch")}).run(1, func() error { return nil })
	if !errors.Is(err, errInstanceUnknown) {
		t.Errorf("run() before setInstance: error = %v, want errInstanceUnknown", err)
	}
}

func TestEpochGuardDoesNotStoreTheEpochWhenTheFileIsCorrupt(t *testing.T) {
	path := filepath.Join(t.TempDir(), "epoch")
	writeFile(t, filepath.Dir(path), "epoch", "garbage")

	if err := (&epochGuard{path: path, uid: testUID}).run(1, func() error { return nil }); err == nil {
		t.Fatal("run() accepted a command although the stored epoch cannot be read")
	}
}

func TestReplicaOfAPIRejectsBadRequests(t *testing.T) {
	path := filepath.Join(t.TempDir(), "epoch")
	if err := writeEpoch(path, 5, testUID); err != nil {
		t.Fatal(err)
	}
	rdb := deadRedis(t) // the rejected requests never reach Redis
	srv := httptest.NewServer(apiHandler(rdb, &epochGuard{path: path, uid: testUID}, &readiness{}))
	defer srv.Close()

	tests := []struct {
		name string
		body string
		want int
	}{
		{"not JSON", "replicaof", http.StatusBadRequest},
		{"no epoch", `{"primaryHost": "cache-0"}`, http.StatusBadRequest},
		{"no primary", `{"epoch": 5}`, http.StatusBadRequest},
		{"stale epoch", `{"epoch": 4, "primaryHost": "cache-0"}`, http.StatusConflict},
		{"Redis down", `{"epoch": 5, "primaryHost": "cache-0"}`, http.StatusServiceUnavailable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resp, err := http.Post(srv.URL+"/replicaof", "application/json", strings.NewReader(tt.body))
			if err != nil {
				t.Fatal(err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != tt.want {
				t.Errorf("POST /replicaof = %d, want %d", resp.StatusCode, tt.want)
			}
		})
	}
}

func TestFenceAndPromoteAPIsRejectBadRequests(t *testing.T) {
	path := filepath.Join(t.TempDir(), "epoch")
	if err := writeEpoch(path, 5, testUID); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(apiHandler(deadRedis(t), &epochGuard{path: path, uid: testUID}, &readiness{}))
	defer srv.Close()

	for _, endpoint := range []string{"/fence", "/promote"} {
		for _, tt := range []struct {
			name string
			body string
			want int
		}{
			{"not JSON", "fence", http.StatusBadRequest},
			{"no epoch", `{}`, http.StatusBadRequest},
			{"stale epoch", `{"epoch": 4}`, http.StatusConflict},
			{"Redis down", `{"epoch": 5}`, http.StatusServiceUnavailable},
		} {
			t.Run(endpoint+" "+tt.name, func(t *testing.T) {
				resp, err := http.Post(srv.URL+endpoint, "application/json", strings.NewReader(tt.body))
				if err != nil {
					t.Fatal(err)
				}
				_ = resp.Body.Close()
				if resp.StatusCode != tt.want {
					t.Errorf("POST %s = %d, want %d", endpoint, resp.StatusCode, tt.want)
				}
			})
		}
	}
}

// deadRedis returns a client of a redis-server that is down: nothing listens on port 1.
// TestGuardRunsEveryChangeAlone checks that the configuration and the cluster
// commands wait for a command of the operator, as every change to Redis
// reads its state before it acts. Redis is down, so a request that does not
// wait answers at once.
func TestGuardRunsEveryChangeAlone(t *testing.T) {
	guard := &epochGuard{path: filepath.Join(t.TempDir(), "epoch"), uid: testUID}
	srv := httptest.NewServer(apiHandler(deadRedis(t), guard, &readiness{}))
	defer srv.Close()

	guard.mu.Lock() // a command of the operator is running
	defer guard.mu.Unlock()
	for path, body := range map[string]string{
		imapi.PathConfig:             `{"persistence":"aof","maxmemoryPolicy":"noeviction","maxmemoryRatio":50}`,
		imapi.ClusterAddSlots.Path(): `{"slots":"0-10"}`,
	} {
		ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+path, strings.NewReader(body))
		resp, err := http.DefaultClient.Do(req)
		cancel()
		if err == nil {
			_ = resp.Body.Close()
			t.Errorf("POST %s = %d while a command ran, want it to wait", path, resp.StatusCode)
		}
	}
}

// TestAddSlotsRejectsBadSlots checks that slots Redis could never take are a
// bad request, 400, and not an error of Redis the operator would retry.
func TestAddSlotsRejectsBadSlots(t *testing.T) {
	srv := httptest.NewServer(apiHandler(deadRedis(t), &epochGuard{}, &readiness{}))
	defer srv.Close()

	for body, want := range map[string]int{
		`{}`:                  http.StatusBadRequest,
		`{"slots":"a-b"}`:     http.StatusBadRequest,
		`{"slots":"100-50"}`:  http.StatusBadRequest,
		`{"slots":"0-16384"}`: http.StatusBadRequest,
		`{"slots":"-1-5"}`:    http.StatusBadRequest,
		`{"slots":"0-16383"}`: http.StatusServiceUnavailable, // Redis is down
		`{"slots":"100"}`:     http.StatusServiceUnavailable,
	} {
		resp, err := http.Post(srv.URL+imapi.ClusterAddSlots.Path(), "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != want {
			t.Errorf("POST addslots %s = %d, want %d", body, resp.StatusCode, want)
		}
	}
}

func deadRedis(t *testing.T) *redis.Client {
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1})
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}
