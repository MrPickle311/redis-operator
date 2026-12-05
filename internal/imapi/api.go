// Package imapi is the contract between the operator and the Instance
// Manager in every Redis Pod: the paths, requests and answers of its HTTP
// API, the command line it runs with, and the names, paths and ports both
// sides agree on. During an upgrade the operator talks to Pods of the
// previous version, so a value here does not change.
package imapi

import "errors"

// The paths of the API, besides the ClusterCommands.
const (
	PathStatus    = "/status"
	PathReplicaOf = "/replicaof"
	PathFence     = "/fence"
	PathPromote   = "/promote"
	PathConfig    = "/config"
)

// ClusterCommand is a command of a node of a Redis Cluster, served at its
// Path with a ClusterRequest.
type ClusterCommand string

const (
	ClusterMeet      ClusterCommand = "meet"
	ClusterAddSlots  ClusterCommand = "addslots"
	ClusterReplicate ClusterCommand = "replicate"
	ClusterFailover  ClusterCommand = "failover"
	ClusterForget    ClusterCommand = "forget"
	ClusterImporting ClusterCommand = "importing"
	ClusterSetNode   ClusterCommand = "setnode"
	// ClusterMigrate answers with a MigrateResponse, the others with a
	// CommandResponse.
	ClusterMigrate ClusterCommand = "migrate"
)

// Path returns the path the command is served at.
func (c ClusterCommand) Path() string {
	return "/cluster/" + string(c)
}

// StatusPort serves the API of the Instance Manager to the operator, over mTLS.
const StatusPort = 8000

// ProbePort is where the kubelet checks the Instance Manager. It serves only
// health endpoints, never anything that changes state, so it needs no TLS.
const ProbePort = 8001

// OperatorCommonName is the only client certificate name the API accepts.
const OperatorCommonName = "redis-operator"

// RoleMaster is how Redis calls its primary, in INFO and CLUSTER NODES.
const RoleMaster = "master"

// RoleReplica is the role INFO replication reports for a replica.
const RoleReplica = "slave"

// InstanceStatus is what GET /status returns: the replication state of Redis
// as INFO replication reports it.
type InstanceStatus struct {
	Role       string `json:"role"` // "master" or "slave"
	MasterHost string `json:"masterHost,omitempty"`
	MasterPort int    `json:"masterPort,omitempty"`
	// ReplID and Offset place the dataset in the replication history: a
	// replica with the ReplID of its primary and the same Offset has every
	// write of the primary.
	ReplID string `json:"replID,omitempty"`
	Offset int64  `json:"offset"`
	// Keys is the number of keys in every database.
	Keys int64 `json:"keys"`
	// AwaitingApproval tells that this restarted primary lets no replica
	// sync until the operator approves its dataset with /promote.
	AwaitingApproval bool `json:"awaitingApproval,omitempty"`
	// ACLDigest identifies the content of <instance>-acl Redis has, see
	// ACLDigest; ACLRejected maps a user to the error Redis gave for it.
	ACLDigest   string            `json:"aclDigest,omitempty"`
	ACLRejected map[string]string `json:"aclRejected,omitempty"`
	// Cluster is set in cluster mode.
	Cluster *ClusterStatus `json:"cluster,omitempty"`
}

// ClusterStatus is the part of GET /status about the Redis Cluster, present
// only in cluster mode.
type ClusterStatus struct {
	NodeID string `json:"nodeID"`
	// MasterID is the node a replica replicates from.
	MasterID string `json:"masterID,omitempty"`
	// Slots the node serves as a master, as CLUSTER NODES lists them: "0-5460".
	Slots []string `json:"slots,omitempty"`
	// State is cluster_state of CLUSTER INFO: ok or fail.
	State string `json:"state"`
	// Nodes are the IDs of the nodes this one knows, itself included. A node
	// still in the handshake of CLUSTER MEET has a temporary ID and is left out.
	Nodes []string `json:"nodes"`
	// Masters are the IDs of the nodes this one sees serving slots, itself
	// included when it is one.
	Masters []string `json:"masters,omitempty"`
	// StaleMaster is set when this replica replicates from an address its
	// master no longer has: Redis takes a new address of the master into the
	// replication only from the master itself, not from the gossip of others.
	StaleMaster bool `json:"staleMaster,omitempty"`
	// Unreachable are the nodes this one flags fail or fail?: down, or known
	// by an address they no longer have.
	Unreachable []string `json:"unreachable,omitempty"`
	// Migrating are the slots this master moves out, to the node of the value.
	Migrating map[int]string `json:"migrating,omitempty"`
	// Importing are the slots this master takes in, from the node of the value.
	Importing map[int]string `json:"importing,omitempty"`
}

// ReplicaOfRequest is the body of POST /replicaof.
type ReplicaOfRequest struct {
	// Epoch is the status.primaryEpoch the operator acted on.
	Epoch int64 `json:"epoch"`
	// PrimaryHost is the Pod DNS name of the primary to replicate from.
	PrimaryHost string `json:"primaryHost"`
}

// EpochRequest is the body of POST /fence and POST /promote.
type EpochRequest struct {
	// Epoch is the status.primaryEpoch the operator acted on.
	Epoch int64 `json:"epoch"`
}

// CommandResponse tells whether a command changed the role or the replication
// target of Redis.
type CommandResponse struct {
	Changed bool `json:"changed"`
}

// ClusterRequest is the body of the POST /cluster/* commands; each one reads
// one field.
type ClusterRequest struct {
	// Host is the Pod DNS name of the node to meet, for /cluster/meet.
	Host string `json:"host,omitempty"`
	// Slots is the range to serve, e.g. "0-5460", for /cluster/addslots.
	Slots string `json:"slots,omitempty"`
	// NodeID is the master to replicate, for /cluster/replicate, the node to
	// forget, for /cluster/forget, the node a slot comes from, for
	// /cluster/importing, goes to, for /cluster/migrate, or belongs to, for
	// /cluster/setnode.
	NodeID string `json:"nodeID,omitempty"`
	// Slot is the slot of /cluster/importing, /cluster/migrate and /cluster/setnode.
	Slot int `json:"slot"`
}

// ErrBusyKey is returned by /cluster/migrate, as 409 Conflict, when a key of
// the slot exists on the target already: MIGRATE overwrites nothing, so a
// person has to delete one of the two.
var ErrBusyKey = errors.New("BUSYKEY")

// MigrateResponse is the answer of /cluster/migrate.
type MigrateResponse struct {
	Changed bool `json:"changed"`
	// Done tells that the node holds no key of the slot any more.
	Done bool `json:"done"`
}
