package instancemanager

import (
	"context"
	_ "embed"
	"errors"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/MrPickle311/redis-operator/internal/imapi"
)

// shutdownTimeout is how long redis-server may take to stop after SIGTERM
// (e.g. to save the dataset) before it is killed.
const shutdownTimeout = 30 * time.Second

// RunInstance runs redis-server and serves the probes until redis-server exits.
// It reads the current primary of the instance from c.
func RunInstance(ctx context.Context, c client.Reader, opts imapi.Options) error {
	ctx = withInstance(ctx, types.NamespacedName{Namespace: opts.Namespace, Name: opts.Instance})
	auth, err := readInternalAuth(imapi.InternalAuthDir)
	if err != nil {
		return err
	}

	rdb := redis.NewClient(&redis.Options{
		Network:     "unix",
		Addr:        imapi.RedisSocketPath,
		Username:    imapi.OperatorUser,
		Password:    auth.operatorPassword,
		DialTimeout: time.Second,
	})
	defer func() { _ = rdb.Close() }()

	ready := &readiness{rdb: rdb}
	go ready.watch(ctx)
	// One guard for every change to Redis, of the operator or of the Instance
	// Manager on its own, so they run one at a time.
	guard := &epochGuard{path: epochPath}
	// Before waiting for the primary: the liveness probe must answer meanwhile.
	probes := &http.Server{
		Addr:              ":" + strconv.Itoa(imapi.ProbePort),
		Handler:           probeHandler(ready),
		ReadHeaderTimeout: 5 * time.Second,
	}
	status := &http.Server{
		Addr:              ":" + strconv.Itoa(imapi.StatusPort),
		Handler:           apiHandler(rdb, guard, ready),
		TLSConfig:         serverTLSConfig(imapi.CertificatesDir),
		ReadHeaderTimeout: 5 * time.Second,
	}
	for _, server := range []*http.Server{probes, status} {
		serve(ctx, server)
		defer func() { _ = server.Close() }()
	}

	// Safe start: a replica starts as a replica, so it never takes writes or
	// serves its stale dataset as a primary before the operator steps in.
	instance, err := waitForInstance(ctx, c, types.NamespacedName{Namespace: opts.Namespace, Name: opts.Instance}, opts.Cluster)
	if err != nil {
		return err
	}
	guard.setInstance(instance.UID)
	var replicaOf string
	if primary := instance.Status.CurrentPrimary; !opts.Cluster && primary != opts.PodName {
		replicaOf = imapi.PodFQDN(primary, opts.Instance, opts.Namespace)
	}
	// A replica needs no approval; a primary waits for one, see redisConfig.
	ready.approved.Store(replicaOf != "" || opts.Cluster)

	limit, err := memoryLimit(cgroupMemoryMax)
	if err != nil {
		return err
	}
	config := imapi.ConfigFor(instance)
	conf := redisConfig(auth, opts, maxmemoryFor(limit, config.MaxmemoryRatio), config.MaxmemoryPolicy,
		replicaOf, aofExists(aofDir))
	// 0600: the file holds the passwords, like the mounted Secret it comes from.
	if err := os.WriteFile(redisConfPath, []byte(conf), 0o600); err != nil {
		return err
	}
	go configureOnStart(ctx, rdb, guard, config, limit, ready)
	self := &selfFencing{
		client: c,
		key:    client.ObjectKeyFromObject(instance),
		pod:    opts.PodName,
		rdb:    rdb,
		guard:  guard,
		last:   instance, lastRead: time.Now(),
	}
	if !opts.Cluster {
		go self.run(ctx)
	}
	if opts.TLS {
		go watchTLS(ctx, rdb)
	}
	users := &aclSync{
		c:     c,
		key:   types.NamespacedName{Namespace: opts.Namespace, Name: imapi.ACLSecretName(opts.Instance)},
		rdb:   rdb,
		guard: guard,
		ready: ready,
	}
	go users.run(ctx)
	return Run(ctx, "redis-server", redisConfPath)
}

// configureOnStart applies config once redis-server answers, and only then
// lets the Pod become Ready, so no client sees the defaults of Redis. Options
// Redis refuses are left to the operator, which reports them.
func configureOnStart(ctx context.Context, rdb *redis.Client, guard *epochGuard, config imapi.ConfigRequest, limit int64, ready *readiness) {
	err := wait.PollUntilContextCancel(ctx, time.Second, true, func(ctx context.Context) (bool, error) {
		err := guard.do(func() error {
			_, err := applyConfig(ctx, rdb, config, limit, aofDir)
			return err
		})
		return err == nil, nil
	})
	if err == nil {
		ready.configured.Store(true)
	}
}

// withInstance returns ctx with a logger that names the RedisInstance as the
// operator does, {"name":...,"namespace":...}, which the dashboards find the
// lines of an instance by.
func withInstance(ctx context.Context, key types.NamespacedName) context.Context {
	type object struct {
		Name      string `json:"name"`
		Namespace string `json:"namespace"`
	}
	return logf.IntoContext(ctx, logf.FromContext(ctx).WithValues("RedisInstance", object{key.Name, key.Namespace}))
}

// serve runs the server in the background, over TLS when it has a TLSConfig.
func serve(ctx context.Context, server *http.Server) {
	go func() {
		var err error
		if server.TLSConfig != nil {
			err = server.ListenAndServeTLS("", "") // the certificates come from TLSConfig
		} else {
			err = server.ListenAndServe()
		}
		if !errors.Is(err, http.ErrServerClosed) {
			logf.FromContext(ctx).Error(err, "Server stopped", "address", server.Addr)
		}
	}()
}

// Run starts the given command (redis-server) and waits until it exits.
// When ctx is cancelled, the process receives SIGTERM instead of the default
// SIGKILL, so redis-server can shut down cleanly.
func Run(ctx context.Context, name string, args ...string) error {
	cmd := exec.CommandContext(ctx, name, args...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	cmd.Cancel = func() error {
		return cmd.Process.Signal(syscall.SIGTERM)
	}
	cmd.WaitDelay = shutdownTimeout

	err := cmd.Run()
	if ctx.Err() != nil && cmd.ProcessState != nil && cmd.ProcessState.Success() {
		return nil // the shutdown we asked for
	}
	return err
}

//go:embed keys.lua
var keysScript []byte

// CopySelf copies the running binary to dest, and KeysScript next to it. The
// initContainer uses it to put the manager into a shared emptyDir, so the
// redis container can run it without the operator image.
func CopySelf(dest string) error {
	if err := os.WriteFile(filepath.Join(filepath.Dir(dest), imapi.KeysScript), keysScript, 0o644); err != nil {
		return err
	}
	self, err := os.Executable()
	if err != nil {
		return err
	}

	src, err := os.Open(self)
	if err != nil {
		return err
	}
	defer func() { _ = src.Close() }()

	dst, err := os.OpenFile(dest, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o755)
	if err != nil {
		return err
	}
	if _, err := io.Copy(dst, src); err != nil {
		_ = dst.Close()
		return err
	}
	return dst.Close()
}
