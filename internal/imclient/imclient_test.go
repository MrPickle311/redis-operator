package imclient

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/MrPickle311/redis-operator/internal/instancemanager"
	"github.com/MrPickle311/redis-operator/internal/pki"
)

var replica = instancemanager.InstanceStatus{Role: "slave", MasterHost: "cache-0.cache-hl.prod.svc", MasterPort: 6379}

func TestStatusAuthenticatesAsTheOperator(t *testing.T) {
	ca := mustCA(t)
	client := newTestClient(t, ca, startInstanceManager(t, ca, func(w http.ResponseWriter, r *http.Request) {
		// The server already verified the chain and the ClientAuth usage.
		if cn := r.TLS.PeerCertificates[0].Subject.CommonName; cn != instancemanager.OperatorCommonName {
			http.Error(w, "unexpected client "+cn, http.StatusForbidden)
			return
		}
		_ = json.NewEncoder(w).Encode(replica)
	}))

	got, err := client.Status(context.Background(), "localhost")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, replica) {
		t.Errorf("Status() = %+v, want %+v", got, replica)
	}
}

func TestStatusRejectsAServerFromAnotherCA(t *testing.T) {
	client := newTestClient(t, mustCA(t), startInstanceManager(t, mustCA(t), func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(replica)
	}))

	if _, err := client.Status(context.Background(), "localhost"); err == nil {
		t.Fatal("Status() trusted a server whose certificate comes from another CA")
	}
}

func TestStatusReturnsTheErrorOfTheInstanceManager(t *testing.T) {
	ca := mustCA(t)
	client := newTestClient(t, ca, startInstanceManager(t, ca, func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "connection refused", http.StatusServiceUnavailable)
	}))

	_, err := client.Status(context.Background(), "localhost")
	if err == nil || !strings.Contains(err.Error(), "503 Service Unavailable: connection refused") {
		t.Fatalf("Status() error = %v, want the 503 with its message", err)
	}
}

func TestReplicaOfSendsTheEpochAndThePrimary(t *testing.T) {
	ca := mustCA(t)
	var got instancemanager.ReplicaOfRequest
	client := newTestClient(t, ca, startInstanceManager(t, ca, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/replicaof" {
			http.Error(w, "unexpected "+r.Method+" "+r.URL.Path, http.StatusNotFound)
			return
		}
		_ = json.NewDecoder(r.Body).Decode(&got)
		_ = json.NewEncoder(w).Encode(instancemanager.CommandResponse{Changed: true})
	}))

	changed, err := client.ReplicaOf(context.Background(), "localhost", 3, replica.MasterHost)
	if err != nil {
		t.Fatal(err)
	}
	want := instancemanager.ReplicaOfRequest{Epoch: 3, PrimaryHost: replica.MasterHost}
	if got != want || !changed {
		t.Errorf("ReplicaOf() sent %+v and returned changed=%v, want %+v and true", got, changed, want)
	}
}

func TestClusterSendsTheCommandAndItsRequest(t *testing.T) {
	ca := mustCA(t)
	var got instancemanager.ClusterRequest
	client := newTestClient(t, ca, startInstanceManager(t, ca, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/cluster/addslots" {
			http.Error(w, "unexpected "+r.Method+" "+r.URL.Path, http.StatusNotFound)
			return
		}
		_ = json.NewDecoder(r.Body).Decode(&got)
		_ = json.NewEncoder(w).Encode(instancemanager.CommandResponse{Changed: true})
	}))

	changed, err := client.Cluster(context.Background(), "localhost", "addslots", instancemanager.ClusterRequest{Slots: "0-5460"})
	if err != nil || !changed || got.Slots != "0-5460" {
		t.Errorf("Cluster() = %v, %v with request %+v, want changed and the slots sent", changed, err, got)
	}
}

func TestMigrateTellsABusyKeyFromOtherErrors(t *testing.T) {
	ca := mustCA(t)
	code := http.StatusConflict
	client := newTestClient(t, ca, startInstanceManager(t, ca, func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, `BUSYKEY: key "k" of slot 7 exists on the target already`, code)
	}))

	_, err := client.Migrate(context.Background(), "localhost", instancemanager.ClusterRequest{Slot: 7})
	if !errors.Is(err, instancemanager.ErrBusyKey) || !strings.Contains(err.Error(), `409 Conflict: BUSYKEY: key "k"`) {
		t.Errorf("Migrate() error = %v, want ErrBusyKey with the message of the Instance Manager", err)
	}
	code = http.StatusServiceUnavailable
	if _, err := client.Migrate(context.Background(), "localhost", instancemanager.ClusterRequest{Slot: 7}); err == nil ||
		errors.Is(err, instancemanager.ErrBusyKey) {
		t.Errorf("Migrate() error = %v on a 503, want an error that is not ErrBusyKey", err)
	}
}

func TestFenceAndPromoteSendTheEpoch(t *testing.T) {
	ca := mustCA(t)
	got := map[string]instancemanager.EpochRequest{}
	client := newTestClient(t, ca, startInstanceManager(t, ca, func(w http.ResponseWriter, r *http.Request) {
		var req instancemanager.EpochRequest
		_ = json.NewDecoder(r.Body).Decode(&req)
		got[r.Method+" "+r.URL.Path] = req
		_ = json.NewEncoder(w).Encode(instancemanager.CommandResponse{Changed: true})
	}))

	if err := client.Fence(context.Background(), "localhost", 4); err != nil {
		t.Fatalf("Fence() error = %v", err)
	}
	promoted, err := client.Promote(context.Background(), "localhost", 4)
	if err != nil {
		t.Fatalf("Promote() error = %v", err)
	}

	want := map[string]instancemanager.EpochRequest{"POST /fence": {Epoch: 4}, "POST /promote": {Epoch: 4}}
	if len(got) != len(want) || got["POST /fence"] != want["POST /fence"] || got["POST /promote"] != want["POST /promote"] {
		t.Errorf("sent %v, want %v", got, want)
	}
	if !promoted {
		t.Error("Promote() = false, want the Changed of the response")
	}
}

func TestConfigSendsTheConfigurationAndReturnsTheRejectedOptions(t *testing.T) {
	ca := mustCA(t)
	var got instancemanager.ConfigRequest
	client := newTestClient(t, ca, startInstanceManager(t, ca, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/config" {
			http.Error(w, "unexpected "+r.Method+" "+r.URL.Path, http.StatusNotFound)
			return
		}
		_ = json.NewDecoder(r.Body).Decode(&got)
		_ = json.NewEncoder(w).Encode(instancemanager.ConfigResponse{
			Changed: true, Rejected: map[string]string{"databases": "can't set immutable config"},
		})
	}))

	req := instancemanager.ConfigRequest{
		Persistence: "aof", MaxmemoryPolicy: "noeviction", MaxmemoryRatio: 75,
		Parameters: map[string]string{"hz": "20"},
	}
	resp, err := client.Config(context.Background(), "localhost", req)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, req) {
		t.Errorf("Config() sent %+v, want %+v", got, req)
	}
	if !resp.Changed || resp.Rejected["databases"] == "" {
		t.Errorf("Config() = %+v, want Changed and the rejected option", resp)
	}
}

// startInstanceManager serves handler over mTLS like an Instance Manager: with
// a server certificate for localhost and only clients from ca.
func startInstanceManager(t *testing.T, ca pki.KeyPair, handler http.HandlerFunc) *httptest.Server {
	t.Helper()
	cert, err := pki.IssueServerCert(ca, []string{"localhost"}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	pair, err := tls.X509KeyPair(cert.CertPEM, cert.KeyPEM)
	if err != nil {
		t.Fatal(err)
	}
	clientCAs := x509.NewCertPool()
	clientCAs.AppendCertsFromPEM(ca.CertPEM)

	srv := httptest.NewUnstartedServer(handler)
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{pair}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: clientCAs}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv
}

// newTestClient returns a client of ca that calls srv instead of the status port.
func newTestClient(t *testing.T, ca pki.KeyPair, srv *httptest.Server) *Client {
	t.Helper()
	client, err := New(ca)
	if err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	if client.port, err = strconv.Atoi(u.Port()); err != nil {
		t.Fatal(err)
	}
	return client
}

func mustCA(t *testing.T) pki.KeyPair {
	t.Helper()
	ca, err := pki.NewCA("test-ca", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	return ca
}

func TestTimeoutsNameNetworkPolicies(t *testing.T) {
	ca := mustCA(t)
	hang := make(chan struct{})
	client := newTestClient(t, ca, startInstanceManager(t, ca, func(http.ResponseWriter, *http.Request) { <-hang }))
	// After the server: cleanups run last first, and closing it waits for the handler.
	t.Cleanup(func() { close(hang) })
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()

	if _, err := client.Status(ctx, "localhost"); err == nil || !strings.Contains(err.Error(), "NetworkPolicy") {
		t.Errorf("Status() error = %v, want the hint about NetworkPolicies", err)
	}
	// Another CA is not a network problem.
	other := newTestClient(t, mustCA(t), startInstanceManager(t, ca, func(http.ResponseWriter, *http.Request) {}))
	if _, err := other.Status(context.Background(), "localhost"); err == nil || strings.Contains(err.Error(), "NetworkPolicy") {
		t.Errorf("Status() error = %v, want no hint about NetworkPolicies", err)
	}
}
