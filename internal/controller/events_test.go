package controller

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/events"

	redisv1 "github.com/MrPickle311/redis-operator/api/v1"
)

// TestEmitOnChange checks that a message with a % reaches the Event as it is,
// e.g. a refusal of Redis or a username, and that a lasting problem is told
// once.
func TestEmitOnChange(t *testing.T) {
	rec := events.NewFakeRecorder(10)
	instance := &redisv1.RedisInstance{}
	message := "Redis refused the rules of app%s: 100% wrong"

	eventRulesRejected.emitOnChange(rec, instance, nil, redisv1.ConditionReady, message)
	if got, want := <-rec.Events, "Warning RulesRejected "+message; got != want {
		t.Errorf("Event = %q, want %q", got, want)
	}

	told := []metav1.Condition{{Type: redisv1.ConditionReady, Message: message}}
	eventRulesRejected.emitOnChange(rec, instance, told, redisv1.ConditionReady, message)
	if len(rec.Events) != 0 {
		t.Errorf("emitted %q again for a condition that already has the message", <-rec.Events)
	}
}
