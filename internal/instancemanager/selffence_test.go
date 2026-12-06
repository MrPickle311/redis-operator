package instancemanager

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	redisv1 "github.com/MrPickle311/redis-operator/api/v1"
)

func TestDecideSelfAction(t *testing.T) {
	fenceOnAPILoss := func(on bool) *redisv1.RedisInstance {
		return &redisv1.RedisInstance{Spec: redisv1.RedisInstanceSpec{Failover: redisv1.FailoverSpec{
			Delay: metav1.Duration{Duration: 30 * time.Second}, FenceOnAPILoss: &on,
		}}}
	}
	withStatus := func(primary, target string) *redisv1.RedisInstance {
		instance := fenceOnAPILoss(true)
		instance.Status = redisv1.RedisInstanceStatus{CurrentPrimary: primary, TargetPrimary: target}
		return instance
	}
	tests := []struct {
		name      string
		instance  *redisv1.RedisInstance // nil: the read failed
		last      *redisv1.RedisInstance
		sinceRead time.Duration
		role      string
		fenced    bool
		want      selfAction
	}{
		{"the primary is this Pod", withStatus("cache-0", ""), nil, 0, "master", false, keepRole},
		{"another Pod became the primary", withStatus("cache-1", ""), nil, 0, "master", false, selfDemote},
		{"no primary recorded yet", withStatus("", ""), nil, 0, "master", false, keepRole},
		// Promoted a moment ago, before the operator recorded it: demoting
		// now would leave the instance without a primary.
		{"this Pod is being promoted", withStatus("cache-1", "cache-0"), nil, 0, "master", false, keepRole},
		{"a replica follows the operator", withStatus("cache-1", ""), nil, 0, "slave", false, keepRole},
		{"the API server is out of reach briefly", nil, fenceOnAPILoss(true), 10 * time.Second, "master", false, keepRole},
		{"the API server is out of reach for half the delay", nil, fenceOnAPILoss(true), 16 * time.Second, "master", false, selfFence},
		{"the fence is renewed while it lasts", nil, fenceOnAPILoss(true), time.Hour, "master", true, selfFence},
		{"fencing on API loss is off", nil, fenceOnAPILoss(false), time.Hour, "master", false, keepRole},
		{"a replica cut off from the API server", nil, fenceOnAPILoss(true), time.Hour, "slave", false, keepRole},
		{"the API server is back", withStatus("cache-0", ""), nil, 0, "master", true, selfUnfence},
		// A switchover fenced this primary; lifting that fence could lose writes.
		{"the API server is back during a switchover", withStatus("cache-0", "cache-1"), nil, 0, "master", true, keepRole},
		{"the fence of a switchover is not ours", withStatus("cache-0", "cache-1"), nil, 0, "master", false, keepRole},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := decideSelfAction(tt.instance, tt.last, tt.sinceRead, tt.role, "cache-0", tt.fenced); got != tt.want {
				t.Errorf("decideSelfAction() = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestLogFence(t *testing.T) {
	var out bytes.Buffer
	key := types.NamespacedName{Namespace: "play", Name: "cache"}
	ctx := withInstance(logf.IntoContext(context.Background(), zap.New(zap.UseDevMode(true), zap.WriteTo(&out))), key)
	s := &selfFencing{key: key, pod: "cache-0", fencedAt: time.Now().Add(-time.Second)}
	s.logFence(ctx, "lifted", "the API server was out of reach")

	// Read the line as the dashboards do: the instance anywhere in it, and
	// the fields from the JSON after the last tab.
	line := strings.TrimSpace(out.String())
	if !strings.Contains(line, "\tFinished self-fence\t") || !strings.Contains(line, `{"name":"cache","namespace":"play"}`) {
		t.Fatalf("line %q lacks the message or the instance", line)
	}
	var fields map[string]any
	if err := json.Unmarshal([]byte(line[strings.LastIndex(line, "\t")+1:]), &fields); err != nil {
		t.Fatalf("no JSON after the last tab of %q: %v", line, err)
	}
	for key, want := range map[string]any{"kind": "self-fence", "outcome": "lifted", "to": "cache-0"} {
		if fields[key] != want {
			t.Errorf("%s = %v, want %v", key, fields[key], want)
		}
	}
}
