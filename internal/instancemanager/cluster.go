package instancemanager

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/MrPickle311/redis-operator/internal/slots"
)

// ClusterBusPort is where the nodes of a Redis Cluster talk to each other.
const ClusterBusPort = 16379

// clusterConfigPath is on the PVC, next to the data: a restarted node keeps
// its ID, its slots and the nodes it knows.
const clusterConfigPath = DataDir + "/nodes.conf"

// clusterConfig returns the lines of redis.conf for a node of a Redis
// Cluster announcing hostname, its Pod DNS name.
func clusterConfig(hostname string, tls bool) string {
	// Replica migration would move a replica to another shard, out of the
	// RedisInstance that owns its Pod.
	conf := fmt.Sprintf(`cluster-enabled yes
cluster-config-file %s
cluster-port %d
cluster-announce-hostname %s
cluster-preferred-endpoint-type hostname
cluster-allow-replica-migration no
`, clusterConfigPath, ClusterBusPort, hostname)
	if tls {
		conf += "tls-cluster yes\n"
	}
	return conf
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

// clusterNode is one line of CLUSTER NODES.
type clusterNode struct {
	id, addr, master     string
	flags                []string
	slots                []string
	migrating, importing map[int]string
}

// parseClusterNodes reads CLUSTER NODES, whose lines are
// "<id> <ip:port@cport[,hostname]> <flags> <master> <ping> <pong> <epoch> <link> <slot>...".
func parseClusterNodes(text string) []clusterNode {
	var nodes []clusterNode
	for line := range strings.Lines(text) {
		fields := strings.Fields(line)
		if len(fields) < 8 {
			continue
		}
		node := clusterNode{
			id:    fields[0],
			addr:  strings.SplitN(fields[1], "@", 2)[0],
			flags: strings.Split(fields[2], ","),
		}
		if fields[3] != "-" {
			node.master = fields[3]
		}
		for _, slot := range fields[8:] {
			// "[1234->-<id>]" moves out, "[1234-<-<id>]" comes in; only the
			// line of myself lists them.
			move, ok := strings.CutPrefix(slot, "[")
			if !ok {
				node.slots = append(node.slots, slot)
				continue
			}
			move = strings.TrimSuffix(move, "]")
			if number, id, found := strings.Cut(move, "->-"); found {
				node.migrating = addMove(node.migrating, number, id)
			} else if number, id, found := strings.Cut(move, "-<-"); found {
				node.importing = addMove(node.importing, number, id)
			}
		}
		nodes = append(nodes, node)
	}
	return nodes
}

func addMove(moves map[int]string, number, id string) map[int]string {
	slot, err := strconv.Atoi(number)
	if err != nil {
		return moves
	}
	if moves == nil {
		moves = map[int]string{}
	}
	moves[slot] = id
	return moves
}

// slotOwner returns the ID of the node that serves slot, or "".
func slotOwner(nodes []clusterNode, slot int) string {
	for _, node := range nodes {
		if slots.Contains(node.slots, slot) {
			return node.id
		}
	}
	return ""
}

// myself returns the node of CLUSTER NODES that answered.
func myself(nodes []clusterNode) (clusterNode, error) {
	for _, node := range nodes {
		if slices.Contains(node.flags, "myself") {
			return node, nil
		}
	}
	return clusterNode{}, fmt.Errorf("CLUSTER NODES lists no node flagged myself")
}

// readNodes reads CLUSTER NODES, with the node that answered.
func readNodes(ctx context.Context, rdb *redis.Client) ([]clusterNode, clusterNode, error) {
	text, err := rdb.ClusterNodes(ctx).Result()
	if err != nil {
		return nil, clusterNode{}, err
	}
	nodes := parseClusterNodes(text)
	self, err := myself(nodes)
	return nodes, self, err
}

func readClusterStatus(ctx context.Context, rdb *redis.Client) (*ClusterStatus, error) {
	nodes, self, err := readNodes(ctx, rdb)
	if err != nil {
		return nil, err
	}
	info, err := rdb.ClusterInfo(ctx).Result()
	if err != nil {
		return nil, err
	}
	status := &ClusterStatus{NodeID: self.id, MasterID: self.master, Slots: self.slots,
		State: infoValue(info, "cluster_state"), Migrating: self.migrating, Importing: self.importing}
	for _, node := range nodes {
		if !slices.Contains(node.flags, "handshake") {
			status.Nodes = append(status.Nodes, node.id)
		}
		if len(node.slots) > 0 {
			status.Masters = append(status.Masters, node.id)
		}
		if slices.Contains(node.flags, "fail") || slices.Contains(node.flags, "fail?") {
			status.Unreachable = append(status.Unreachable, node.id)
		}
	}
	if master := slices.IndexFunc(nodes, func(n clusterNode) bool { return n.id == self.master }); master >= 0 {
		replication, err := rdb.Info(ctx, "replication").Result()
		if err != nil {
			return nil, err
		}
		// The IP only: with TLS, CLUSTER NODES gives port 0.
		host := infoValue(replication, "master_host")
		status.StaleMaster = host != "" && host != nodeIP(nodes[master])
	}
	return status, nil
}

// nodeIP returns the IP of the address of a node in CLUSTER NODES.
func nodeIP(n clusterNode) string {
	host, _, _ := net.SplitHostPort(n.addr)
	return host
}

// infoValue returns the value of a "field:value" line of INFO.
func infoValue(info, field string) string {
	for line := range strings.Lines(info) {
		if value, ok := strings.CutPrefix(strings.TrimSpace(line), field+":"); ok {
			return value
		}
	}
	return ""
}

// clusterHandlers serves the commands the operator builds and repairs a Redis
// Cluster with. Each one is idempotent and returns whether it changed
// anything; Redis refuses them outside cluster mode.
func clusterHandlers(mux *http.ServeMux, rdb *redis.Client) {
	commands := map[string]func(context.Context, *redis.Client, ClusterRequest) (bool, error){
		"meet":      clusterMeet,
		"addslots":  clusterAddSlots,
		"replicate": clusterReplicate,
		"failover":  clusterFailover,
		"forget":    clusterForget,
		"importing": clusterImporting,
		"setnode":   clusterSetNode,
	}
	// One at a time: each reads the state of the node before it acts.
	var mu sync.Mutex
	serve := func(name string, command func(context.Context, ClusterRequest) (any, error)) {
		mux.HandleFunc("POST /cluster/"+name, func(w http.ResponseWriter, r *http.Request) {
			var req ClusterRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, "expected a JSON body", http.StatusBadRequest)
				return
			}
			mu.Lock()
			defer mu.Unlock()
			response, err := command(r.Context(), req)
			if errors.Is(err, ErrBusyKey) {
				http.Error(w, err.Error(), http.StatusConflict)
				return
			}
			if err != nil {
				http.Error(w, err.Error(), http.StatusServiceUnavailable)
				return
			}
			writeJSON(w, response)
		})
	}
	for name, command := range commands {
		serve(name, func(ctx context.Context, req ClusterRequest) (any, error) {
			changed, err := command(ctx, rdb, req)
			return CommandResponse{Changed: changed}, err
		})
	}
	serve("migrate", func(ctx context.Context, req ClusterRequest) (any, error) {
		return clusterMigrate(ctx, rdb, req, migrateBudget)
	})
}

// clusterMeet introduces the node req.Host. CLUSTER MEET takes only an IP, so
// the name is resolved here, in the Pod.
func clusterMeet(ctx context.Context, rdb *redis.Client, req ClusterRequest) (bool, error) {
	if req.Host == "" {
		return false, fmt.Errorf("host is required")
	}
	ips, err := net.DefaultResolver.LookupHost(ctx, req.Host)
	if err != nil {
		return false, err
	}
	nodes, _, err := readNodes(ctx, rdb)
	if err != nil {
		return false, err
	}
	// The IP only: with TLS, CLUSTER NODES gives port 0.
	if slices.ContainsFunc(nodes, func(n clusterNode) bool { return nodeIP(n) == ips[0] }) {
		return false, nil
	}
	return true, rdb.ClusterMeet(ctx, ips[0], strconv.Itoa(RedisPort)).Err()
}

// clusterAddSlots makes the node serve req.Slots, unless it already does. A
// node that serves other slots is refused: moving slots is not this.
func clusterAddSlots(ctx context.Context, rdb *redis.Client, req ClusterRequest) (bool, error) {
	start, end, found := strings.Cut(req.Slots, "-")
	if !found {
		return false, fmt.Errorf("slots must be a range like 0-5460, got %q", req.Slots)
	}
	status, err := readClusterStatus(ctx, rdb)
	if err != nil {
		return false, err
	}
	if slices.Equal(status.Slots, []string{req.Slots}) {
		return false, nil
	}
	if len(status.Slots) > 0 {
		return false, fmt.Errorf("the node already serves the slots %v", status.Slots)
	}
	return true, rdb.Do(ctx, "CLUSTER", "ADDSLOTSRANGE", start, end).Err()
}

// clusterReplicate makes the node a replica of the master req.NodeID.
func clusterReplicate(ctx context.Context, rdb *redis.Client, req ClusterRequest) (bool, error) {
	status, err := readClusterStatus(ctx, rdb)
	if err != nil {
		return false, err
	}
	if status.MasterID == req.NodeID && !status.StaleMaster {
		return false, nil
	}
	// Again for the same master: the replication takes its current address.
	return true, rdb.ClusterReplicate(ctx, req.NodeID).Err()
}

// clusterFailover makes a replica take over from its master with CLUSTER
// FAILOVER: the master stops writes until the replica has them all, and the
// masters vote as in a failover. It returns at once; GET /status tells when
// the node became the master.
func clusterFailover(ctx context.Context, rdb *redis.Client, _ ClusterRequest) (bool, error) {
	status, err := readStatus(ctx, rdb)
	if err != nil {
		return false, err
	}
	if status.Role == RoleMaster {
		return false, nil
	}
	return true, rdb.ClusterFailover(ctx).Err()
}

// clusterForget removes req.NodeID, e.g. the old ID of a node that lost its
// volume. Every node must forget it within a minute, or gossip brings it back.
func clusterForget(ctx context.Context, rdb *redis.Client, req ClusterRequest) (bool, error) {
	err := rdb.ClusterForget(ctx, req.NodeID).Err()
	if err != nil && strings.Contains(err.Error(), "Unknown node") {
		return false, nil
	}
	return err == nil, err
}

// migrateBudget is how long one /cluster/migrate moves keys before it
// answers, well below the timeout of the client of the operator.
const migrateBudget = 5 * time.Second

// migrateBatch is how many keys one MIGRATE moves.
const migrateBatch = 100

// clusterImporting makes this master take in req.Slot from the master
// req.NodeID: it accepts the keys MIGRATE sends and the commands of clients
// sent there by ASK. A slot it serves already needs nothing.
func clusterImporting(ctx context.Context, rdb *redis.Client, req ClusterRequest) (bool, error) {
	status, err := readClusterStatus(ctx, rdb)
	if err != nil {
		return false, err
	}
	if slots.Contains(status.Slots, req.Slot) || status.Importing[req.Slot] == req.NodeID {
		return false, nil
	}
	return true, rdb.Do(ctx, "CLUSTER", "SETSLOT", req.Slot, "IMPORTING", req.NodeID).Err()
}

// clusterMigrate moves the keys of req.Slot to the master req.NodeID at
// req.Host, which must be importing it, for up to budget. Done means the slot
// is empty here, or served by the target already; then /cluster/setnode hands
// it over. A slot that another node serves is an error: after a failover of
// this master its keys are on the new one, and handing the slot over would
// lose them. A key that exists on the target already stops it: overwriting it
// could lose the newer of the two, so a person decides.
func clusterMigrate(ctx context.Context, rdb *redis.Client, req ClusterRequest, budget time.Duration) (MigrateResponse, error) {
	nodes, self, err := readNodes(ctx, rdb)
	if err != nil {
		return MigrateResponse{}, err
	}
	if !slots.Contains(self.slots, req.Slot) {
		if owner := slotOwner(nodes, req.Slot); owner != req.NodeID {
			return MigrateResponse{}, fmt.Errorf("slot %d is served by %q, neither this node nor the target", req.Slot, owner)
		}
		return MigrateResponse{Done: true}, nil
	}
	var response MigrateResponse
	if self.migrating[req.Slot] != req.NodeID {
		if err := rdb.Do(ctx, "CLUSTER", "SETSLOT", req.Slot, "MIGRATING", req.NodeID).Err(); err != nil {
			return response, err
		}
		response.Changed = true
	}
	deadline := time.Now().Add(budget)
	for time.Now().Before(deadline) {
		keys, err := rdb.ClusterGetKeysInSlot(ctx, req.Slot, migrateBatch).Result()
		if err != nil {
			return response, err
		}
		if len(keys) == 0 {
			response.Done = true
			return response, nil
		}
		if err := migrateKeys(ctx, rdb, req, keys); err != nil {
			return response, err
		}
		response.Changed = true
	}
	return response, nil
}

// migrateKeys sends keys of req.Slot to the target with one MIGRATE. A key
// the target has already fails them all with BUSYKEY; then they go one by
// one, to name the key.
func migrateKeys(ctx context.Context, rdb *redis.Client, req ClusterRequest, keys []string) error {
	if err := migrate(ctx, rdb, req.Host, keys); !isBusyKey(err) {
		return err
	}
	for _, key := range keys {
		if err := migrate(ctx, rdb, req.Host, []string{key}); isBusyKey(err) {
			return fmt.Errorf("%w: key %q of slot %d exists on the target already", ErrBusyKey, key, req.Slot)
		} else if err != nil {
			return err
		}
	}
	return nil
}

// migrate runs MIGRATE of keys to the node at host, logged in as this node
// is: the target knows the user, as the cluster has one Secret.
func migrate(ctx context.Context, rdb *redis.Client, host string, keys []string) error {
	args := []any{"MIGRATE", host, RedisPort, "", 0, 5000}
	if opts := rdb.Options(); opts.Password != "" {
		args = append(args, "AUTH2", opts.Username, opts.Password)
	}
	args = append(args, "KEYS")
	for _, key := range keys {
		args = append(args, key)
	}
	return rdb.Do(ctx, args...).Err()
}

func isBusyKey(err error) bool {
	return err != nil && strings.Contains(err.Error(), ErrBusyKey.Error())
}

// clusterSetNode hands req.Slot to the master req.NodeID: on the target it
// ends the import, on the source, emptied by /cluster/migrate, it ends the
// migration, and the other masters learn it sooner than by gossip.
func clusterSetNode(ctx context.Context, rdb *redis.Client, req ClusterRequest) (bool, error) {
	nodes, self, err := readNodes(ctx, rdb)
	if err != nil {
		return false, err
	}
	_, migrating := self.migrating[req.Slot]
	_, importing := self.importing[req.Slot]
	if slotOwner(nodes, req.Slot) == req.NodeID && !migrating && !importing {
		return false, nil
	}
	return true, rdb.Do(ctx, "CLUSTER", "SETSLOT", req.Slot, "NODE", req.NodeID).Err()
}
