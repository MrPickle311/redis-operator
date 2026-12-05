package instancemanager

import (
	"context"
	"fmt"
	"os"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"

	redisv1 "github.com/MrPickle311/redis-operator/api/v1"
)

// waitForInstance returns the RedisInstance once its status.currentPrimary is
// set, which the operator does once the first Pod has an IP. In cluster mode
// Redis Cluster elects the masters, so the first read is enough.
func waitForInstance(ctx context.Context, c client.Reader, key types.NamespacedName, cluster bool) (*redisv1.RedisInstance, error) {
	var instance redisv1.RedisInstance
	err := wait.PollUntilContextCancel(ctx, instancePollInterval, true, func(ctx context.Context) (bool, error) {
		if err := c.Get(ctx, key, &instance); err != nil {
			// The API server may be unreachable for a moment: try again.
			fmt.Fprintln(os.Stderr, "Could not read RedisInstance:", err)
			return false, nil
		}
		return cluster || instance.Status.CurrentPrimary != "", nil
	})
	return &instance, err
}
