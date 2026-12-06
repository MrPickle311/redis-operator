package instancemanager

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/MrPickle311/redis-operator/internal/imapi"
	"github.com/MrPickle311/redis-operator/internal/slots"
)

// clusterConfigPath is on the PVC, next to the data: a restarted node keeps
// its ID, its slots and the nodes it knows.
const clusterConfigPath = imapi.DataDir + "/nodes.conf"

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
`, clusterConfigPath, imapi.ClusterBusPort, hostname)
	if tls {
		conf += "tls-cluster yes\n"
	}
	return conf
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

func readClusterStatus(ctx context.Context, rdb *redis.Client) (*imapi.ClusterStatus, error) {
	nodes, self, err := readNodes(ctx, rdb)
	if err != nil {
		return nil, err
	}
	info, err := rdb.ClusterInfo(ctx).Result()
	if err != nil {
		return nil, err
	}
	status := &imapi.ClusterStatus{NodeID: self.id, MasterID: self.master, Slots: self.slots,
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
func clusterHandlers(mux *http.ServeMux, rdb *redis.Client, guard *epochGuard) {
	commands := map[imapi.ClusterCommand]func(context.Context, *redis.Client, imapi.ClusterRequest) (bool, error){
		imapi.ClusterMeet:      clusterMeet,
		imapi.ClusterAddSlots:  clusterAddSlots,
		imapi.ClusterReplicate: clusterReplicate,
		imapi.ClusterFailover:  clusterFailover,
		imapi.ClusterForget:    clusterForget,
		imapi.ClusterImporting: clusterImporting,
		imapi.ClusterSetNode:   clusterSetNode,
	}
	valid := map[imapi.ClusterCommand]func(imapi.ClusterRequest) bool{
		imapi.ClusterAddSlots: func(req imapi.ClusterRequest) bool { _, _, ok := validSlots(req); return ok },
	}
	serve := func(name imapi.ClusterCommand, command func(context.Context, imapi.ClusterRequest) (any, error)) {
		mux.HandleFunc("POST "+name.Path(), func(w http.ResponseWriter, r *http.Request) {
			req, ok := decode(w, r, "expected a JSON body, with slots like 0-5460 for addslots", valid[name])
			if !ok {
				return
			}
			var response any
			err := guard.do(func() (err error) {
				response, err = command(r.Context(), req)
				return err
			})
			writeResult(w, response, err)
		})
	}
	for name, command := range commands {
		serve(name, func(ctx context.Context, req imapi.ClusterRequest) (any, error) {
			changed, err := command(ctx, rdb, req)
			return imapi.CommandResponse{Changed: changed}, err
		})
	}
	serve(imapi.ClusterMigrate, func(ctx context.Context, req imapi.ClusterRequest) (any, error) {
		return clusterMigrate(ctx, rdb, req, migrateBudget)
	})
}

// clusterMeet introduces the node req.Host. CLUSTER MEET takes only an IP, so
// the name is resolved here, in the Pod.
func clusterMeet(ctx context.Context, rdb *redis.Client, req imapi.ClusterRequest) (bool, error) {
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
	return true, rdb.ClusterMeet(ctx, ips[0], strconv.Itoa(imapi.RedisPort)).Err()
}

// clusterAddSlots makes the node serve req.Slots, unless it already does. A
// node that serves other slots is refused: moving slots is not this.
func clusterAddSlots(ctx context.Context, rdb *redis.Client, req imapi.ClusterRequest) (bool, error) {
	first, last, ok := validSlots(req)
	if !ok {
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
	return true, rdb.Do(ctx, "CLUSTER", "ADDSLOTSRANGE", first, last).Err()
}

// validSlots parses req.Slots, a range of slots that exist.
func validSlots(req imapi.ClusterRequest) (first, last int, ok bool) {
	first, last, ok = slots.ParseRange(req.Slots)
	return first, last, ok && last < slots.Count
}

// clusterReplicate makes the node a replica of the master req.NodeID.
func clusterReplicate(ctx context.Context, rdb *redis.Client, req imapi.ClusterRequest) (bool, error) {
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
func clusterFailover(ctx context.Context, rdb *redis.Client, _ imapi.ClusterRequest) (bool, error) {
	status, err := readStatus(ctx, rdb)
	if err != nil {
		return false, err
	}
	if status.Role == imapi.RoleMaster {
		return false, nil
	}
	return true, rdb.ClusterFailover(ctx).Err()
}

// clusterForget removes req.NodeID, e.g. the old ID of a node that lost its
// volume. Every node must forget it within a minute, or gossip brings it back.
func clusterForget(ctx context.Context, rdb *redis.Client, req imapi.ClusterRequest) (bool, error) {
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
func clusterImporting(ctx context.Context, rdb *redis.Client, req imapi.ClusterRequest) (bool, error) {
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
func clusterMigrate(ctx context.Context, rdb *redis.Client, req imapi.ClusterRequest, budget time.Duration) (imapi.MigrateResponse, error) {
	nodes, self, err := readNodes(ctx, rdb)
	if err != nil {
		return imapi.MigrateResponse{}, err
	}
	if !slots.Contains(self.slots, req.Slot) {
		if owner := slotOwner(nodes, req.Slot); owner != req.NodeID {
			return imapi.MigrateResponse{}, fmt.Errorf("slot %d is served by %q, neither this node nor the target", req.Slot, owner)
		}
		return imapi.MigrateResponse{Done: true}, nil
	}
	var response imapi.MigrateResponse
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
func migrateKeys(ctx context.Context, rdb *redis.Client, req imapi.ClusterRequest, keys []string) error {
	if err := migrate(ctx, rdb, req.Host, keys); !isBusyKey(err) {
		return err
	}
	for _, key := range keys {
		if err := migrate(ctx, rdb, req.Host, []string{key}); isBusyKey(err) {
			return fmt.Errorf("%w: key %q of slot %d exists on the target already", imapi.ErrBusyKey, key, req.Slot)
		} else if err != nil {
			return err
		}
	}
	return nil
}

// migrate runs MIGRATE of keys to the node at host, logged in as this node
// is: the target knows the user, as the cluster has one Secret.
func migrate(ctx context.Context, rdb *redis.Client, host string, keys []string) error {
	args := []any{"MIGRATE", host, imapi.RedisPort, "", 0, 5000}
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
	return err != nil && strings.Contains(err.Error(), imapi.ErrBusyKey.Error())
}

// clusterSetNode hands req.Slot to the master req.NodeID: on the target it
// ends the import, on the source, emptied by /cluster/migrate, it ends the
// migration, and the other masters learn it sooner than by gossip.
func clusterSetNode(ctx context.Context, rdb *redis.Client, req imapi.ClusterRequest) (bool, error) {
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
