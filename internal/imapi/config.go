package imapi

import (
	redisv1 "github.com/MrPickle311/redis-operator/api/v1"
)

// ConfigRequest is the body of POST /config: the configuration of
// spec.redis that the running Redis must have.
type ConfigRequest struct {
	Persistence     redisv1.Persistence `json:"persistence"`
	MaxmemoryPolicy string              `json:"maxmemoryPolicy"`
	MaxmemoryRatio  int                 `json:"maxmemoryRatio"`
	// MinReplicasToWrite and MinReplicasMaxLag are spec.replication.
	MinReplicasToWrite int               `json:"minReplicasToWrite"`
	MinReplicasMaxLag  int               `json:"minReplicasMaxLag"`
	Parameters         map[string]string `json:"parameters,omitempty"`
}

// ConfigFor returns the configuration of spec.redis of instance. The operator
// sends it to every running Pod, and the Instance Manager applies it at start.
func ConfigFor(instance *redisv1.RedisInstance) ConfigRequest {
	parameters := make(map[string]string, len(instance.Spec.Redis.Parameters))
	for name, value := range instance.Spec.Redis.Parameters {
		parameters[name] = string(value)
	}
	return ConfigRequest{
		Persistence:     instance.Spec.Redis.Persistence,
		MaxmemoryPolicy: instance.Spec.Redis.MaxmemoryPolicy,
		MaxmemoryRatio:  int(instance.Spec.Redis.MaxmemoryRatio),
		Parameters:      parameters,

		MinReplicasToWrite: int(instance.Spec.Replication.MinReplicasToWrite),
		MinReplicasMaxLag:  int(instance.Spec.Replication.MinReplicasMaxLag),
	}
}

// ConfigResponse tells whether POST /config changed Redis, and which options
// Redis refused.
type ConfigResponse struct {
	Changed bool `json:"changed"`
	// Rejected maps an option to the error of CONFIG SET, e.g. for a wrong
	// value or an option Redis cannot change while it runs.
	Rejected map[string]string `json:"rejected,omitempty"`
}
