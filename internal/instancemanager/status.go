package instancemanager

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/redis/go-redis/v9"
	corev1 "k8s.io/api/core/v1"

	redisv1 "github.com/MrPickle311/redis-operator/api/v1"
	"github.com/MrPickle311/redis-operator/internal/imapi"
	"github.com/MrPickle311/redis-operator/internal/pki"
)

// apiHandler serves the API of the Instance Manager. guard runs its commands
// and keeps the highest epoch it has accepted; ready holds whether the
// operator approved this primary.
func apiHandler(rdb *redis.Client, guard *epochGuard, ready *readiness) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+imapi.PathStatus, statusHandler(rdb, ready))
	epochHandlers(mux, rdb, guard, ready)
	mux.HandleFunc("POST "+imapi.PathConfig, configHandler(rdb, guard))
	clusterHandlers(mux, rdb, guard)
	return mux
}

// statusHandler answers the status of Redis, with whether this primary waits
// for the approval of the operator and which users it has.
func statusHandler(rdb *redis.Client, ready *readiness) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		status, err := readStatus(r.Context(), rdb)
		if err == nil {
			status.AwaitingApproval = status.Role == imapi.RoleMaster && !ready.approved.Load()
			if acl := ready.acl.Load(); acl != nil {
				status.ACLDigest, status.ACLRejected = acl.Digest, acl.Rejected
			}
		}
		writeResult(w, status, err)
	}
}

// epochHandlers serves the commands that move the primary, each for an
// epoch, see epochGuard.
func epochHandlers(mux *http.ServeMux, rdb *redis.Client, guard *epochGuard, ready *readiness) {
	mux.HandleFunc("POST "+imapi.PathReplicaOf, func(w http.ResponseWriter, r *http.Request) {
		req, ok := decode(w, r, "expected a JSON body with epoch >= 1 and primaryHost",
			func(req imapi.ReplicaOfRequest) bool { return req.Epoch >= 1 && req.PrimaryHost != "" })
		if ok {
			runCommand(w, guard, req.Epoch, func() (bool, error) { return replicaOf(r.Context(), rdb, req.PrimaryHost) })
		}
	})
	mux.HandleFunc("POST "+imapi.PathFence, func(w http.ResponseWriter, r *http.Request) {
		if epoch, ok := decodeEpoch(w, r); ok {
			runCommand(w, guard, epoch, func() (bool, error) { return true, fence(r.Context(), rdb) })
		}
	})
	mux.HandleFunc("POST "+imapi.PathPromote, func(w http.ResponseWriter, r *http.Request) {
		if epoch, ok := decodeEpoch(w, r); ok {
			runCommand(w, guard, epoch, func() (bool, error) {
				changed, err := promote(r.Context(), rdb)
				if err == nil && !ready.approved.Swap(true) {
					changed = true // the approval of a restarted primary
				}
				return changed, err
			})
		}
	})
}

// configHandler applies the configuration. No epoch: it does not depend on
// which Pod is the primary.
func configHandler(rdb *redis.Client, guard *epochGuard) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		req, ok := decode(w, r, "expected a JSON body with persistence, maxmemoryPolicy and maxmemoryRatio",
			func(req imapi.ConfigRequest) bool {
				return req.MaxmemoryPolicy != "" && req.MaxmemoryRatio >= 1 && slices.Contains(
					[]redisv1.Persistence{redisv1.PersistenceAOF, redisv1.PersistenceRDB, redisv1.PersistenceNone}, req.Persistence)
			})
		if !ok {
			return
		}
		var resp imapi.ConfigResponse
		err := guard.do(func() error {
			limit, err := memoryLimit(cgroupMemoryMax)
			if err == nil {
				resp, err = applyConfig(r.Context(), rdb, req, limit, aofDir)
			}
			return err
		})
		writeResult(w, resp, err)
	}
}

// decode reads the JSON body of r as a T. It answers 400 with message and
// returns false when the body is not one, or when valid rejects it.
func decode[T any](w http.ResponseWriter, r *http.Request, message string, valid func(T) bool) (T, bool) {
	var req T
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || valid != nil && !valid(req) {
		http.Error(w, message, http.StatusBadRequest)
		return req, false
	}
	return req, true
}

// decodeEpoch reads an EpochRequest, see decode.
func decodeEpoch(w http.ResponseWriter, r *http.Request) (int64, bool) {
	req, ok := decode(w, r, "expected a JSON body with epoch >= 1", func(req imapi.EpochRequest) bool { return req.Epoch >= 1 })
	return req.Epoch, ok
}

// runCommand runs command under the epoch guard and writes the outcome:
// 409 for a stale epoch, 503 when Redis fails.
func runCommand(w http.ResponseWriter, guard *epochGuard, epoch int64, command func() (bool, error)) {
	var resp imapi.CommandResponse
	err := guard.run(epoch, func() (err error) {
		resp.Changed, err = command()
		return err
	})
	writeResult(w, resp, err)
}

// writeResult writes v as the answer, or err: 409 Conflict for a stale epoch
// or, from /cluster/migrate, a busy key; 503 when Redis fails. A command
// returns only one of the two conflicts, so the operator tells them apart by
// the path.
func writeResult(w http.ResponseWriter, v any, err error) {
	switch {
	case errors.Is(err, errStaleEpoch), errors.Is(err, imapi.ErrBusyKey):
		http.Error(w, err.Error(), http.StatusConflict)
	case err != nil:
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
	default:
		writeJSON(w, v)
	}
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func readStatus(ctx context.Context, rdb *redis.Client) (imapi.InstanceStatus, error) {
	info, err := rdb.InfoMap(ctx, "replication", "keyspace", "cluster").Result()
	if err != nil {
		return imapi.InstanceStatus{}, err
	}
	status, err := parseStatus(info["Replication"])
	if err != nil {
		return imapi.InstanceStatus{}, err
	}
	status.Keys = countKeys(info["Keyspace"])
	if info["Cluster"]["cluster_enabled"] == "1" {
		status.Cluster, err = readClusterStatus(ctx, rdb)
	}
	return status, err
}

// countKeys sums the keys of every database in INFO keyspace, whose lines
// read "db0:keys=150,expires=0,avg_ttl=0".
func countKeys(keyspace map[string]string) int64 {
	var keys int64
	for _, db := range keyspace {
		for field := range strings.SplitSeq(db, ",") {
			if value, ok := strings.CutPrefix(field, "keys="); ok {
				n, _ := strconv.ParseInt(value, 10, 64)
				keys += n
			}
		}
	}
	return keys
}

// parseStatus reads the fields of INFO replication the operator needs.
func parseStatus(replication map[string]string) (imapi.InstanceStatus, error) {
	status := imapi.InstanceStatus{
		Role:       replication["role"],
		MasterHost: replication["master_host"],
		ReplID:     replication["master_replid"],
	}
	var err error
	if port, ok := replication["master_port"]; ok {
		if status.MasterPort, err = strconv.Atoi(port); err != nil {
			return imapi.InstanceStatus{}, err
		}
	}
	if offset, ok := replication["master_repl_offset"]; ok {
		if status.Offset, err = strconv.ParseInt(offset, 10, 64); err != nil {
			return imapi.InstanceStatus{}, err
		}
	}
	return status, nil
}

// serverTLSConfig accepts only clients with a certificate from the CA in dir
// and the OperatorCommonName. The files are read on every handshake, because
// the kubelet updates the mounted Secret in place when the operator renews it.
func serverTLSConfig(dir string) *tls.Config {
	return &tls.Config{
		MinVersion: tls.VersionTLS13,
		GetConfigForClient: func(*tls.ClientHelloInfo) (*tls.Config, error) {
			return loadServerTLSConfig(dir)
		},
	}
}

func loadServerTLSConfig(dir string) (*tls.Config, error) {
	cert, err := tls.LoadX509KeyPair(filepath.Join(dir, corev1.TLSCertKey), filepath.Join(dir, corev1.TLSPrivateKeyKey))
	if err != nil {
		return nil, err
	}
	caPEM, err := os.ReadFile(filepath.Join(dir, imapi.CACertKey))
	if err != nil {
		return nil, err
	}
	clientCAs, err := pki.CertPool(caPEM)
	if err != nil {
		return nil, err
	}

	return &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert},
		// Verification also requires the ClientAuth usage, so the server
		// certificate of another instance cannot be used to log in.
		ClientAuth: tls.RequireAndVerifyClientCert,
		ClientCAs:  clientCAs,
		VerifyConnection: func(cs tls.ConnectionState) error {
			if cn := cs.PeerCertificates[0].Subject.CommonName; cn != imapi.OperatorCommonName {
				return fmt.Errorf("client %q is not the operator", cn)
			}
			return nil
		},
	}, nil
}
