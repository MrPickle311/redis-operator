package imapi

import (
	"flag"
	"fmt"
	"strconv"

	redisv1 "github.com/MrPickle311/redis-operator/api/v1"
)

// The Pod runs the operator binary as the Instance Manager: the initContainer
// with CommandBootstrap and ManagerPath, which copies it there, and the redis
// container from ManagerPath with Options.Args: CommandInstance, CommandRun
// and the flags.
const (
	CommandBootstrap = "bootstrap"
	CommandInstance  = "instance"
	CommandRun       = "run"
)

// The Downward API sets these in the redis container, for Options.PodName
// and Options.Namespace.
const (
	EnvPodName      = "POD_NAME"
	EnvPodNamespace = "POD_NAMESPACE"
)

// The flags of "instance run".
const (
	flagInstance      = "instance"
	flagDatabases     = "databases"
	flagIOThreads     = "io-threads"
	flagDefaultUser   = "default-user"
	flagCluster       = "cluster"
	flagTLS           = "tls"
	flagTLSClientAuth = "tls-client-auth"
)

// Options are the settings the operator passes to "instance run".
type Options struct {
	// Instance is the name of the RedisInstance the Pod belongs to.
	Instance string
	// PodName and Namespace identify the Pod; they come from the Downward API.
	PodName   string
	Namespace string
	// DefaultUser enables the passwordless default user of Redis.
	DefaultUser bool
	// Databases and IOThreads are spec.redis.startup: Redis reads them only
	// at start, so they come as flags, and a change replaces the Pod.
	Databases int
	IOThreads int
	// TLS makes Redis take only TLS connections, with the certificate in TLSDir.
	TLS bool
	// TLSClientAuth is spec.tls.clientAuth: none, optional or required.
	TLSClientAuth string
	// Cluster makes Redis a node of a Redis Cluster, which elects the masters
	// by itself: no safe start, approval or self-fencing, which are for the
	// primary the operator chooses.
	Cluster bool
}

// Args returns the command line of "instance run" with o, which BindFlags
// reads back. PodName and Namespace come from the environment instead.
func (o Options) Args() []string {
	args := []string{CommandInstance, CommandRun,
		"--" + flagInstance + "=" + o.Instance,
		"--" + flagDatabases + "=" + strconv.Itoa(o.Databases),
		"--" + flagIOThreads + "=" + strconv.Itoa(o.IOThreads),
	}
	if o.DefaultUser {
		args = append(args, "--"+flagDefaultUser)
	}
	if o.Cluster {
		args = append(args, "--"+flagCluster)
	}
	if o.TLS {
		args = append(args, "--"+flagTLS)
		if o.TLSClientAuth != "" && o.TLSClientAuth != string(redisv1.TLSClientAuthNone) {
			args = append(args, "--"+flagTLSClientAuth+"="+o.TLSClientAuth)
		}
	}
	return args
}

// BindFlags defines the flags of Args in fs, to be parsed into o.
func (o *Options) BindFlags(fs *flag.FlagSet) {
	fs.StringVar(&o.Instance, flagInstance, "", "Name of the RedisInstance of this Pod")
	fs.BoolVar(&o.DefaultUser, flagDefaultUser, false, "Enable the passwordless default user")
	fs.IntVar(&o.Databases, flagDatabases, 16, "Number of logical databases of Redis")
	fs.IntVar(&o.IOThreads, flagIOThreads, 1, "Number of threads that serve the clients of Redis")
	fs.BoolVar(&o.TLS, flagTLS, false, "Take only TLS connections, with the certificate in "+TLSDir)
	fs.BoolVar(&o.Cluster, flagCluster, false, "Run Redis as a node of a Redis Cluster")
	fs.StringVar(&o.TLSClientAuth, flagTLSClientAuth, string(redisv1.TLSClientAuthNone),
		"Whether clients must show a certificate: none, optional or required")
}

// RedisPort is where redis-server listens, in every Pod.
const RedisPort = 6379

// ClusterBusPort is where the nodes of a Redis Cluster talk to each other.
const ClusterBusPort = 16379

// HeadlessServiceName returns the name of the headless Service that gives
// every Pod of the instance a stable DNS record.
func HeadlessServiceName(instance string) string {
	return instance + HeadlessSuffix
}

// HeadlessSuffix ends the name of the headless Service of an instance.
const HeadlessSuffix = "-hl"

// PodFQDN returns the stable DNS name of a Pod of the instance. Unlike the Pod
// IP, it does not change when the Pod is recreated.
func PodFQDN(pod, instance, namespace string) string {
	return fmt.Sprintf("%s.%s.%s.svc", pod, HeadlessServiceName(instance), namespace)
}

// ControllerDir is the emptyDir the Instance Manager binary is copied to:
// writable, private to the Pod and gone with it.
const ControllerDir = "/controller"

// RedisSocketPath is where the Instance Manager and the exporter reach
// redis-server: a unix socket in ControllerDir, so it needs no TLS and no
// certificate for "localhost", and nothing outside the Pod can reach it.
const RedisSocketPath = ControllerDir + "/redis.sock"

// ManagerPath is where the initContainer copies the Instance Manager binary.
const ManagerPath = ControllerDir + "/manager"

// KeysScript is the Lua script with which the redis_exporter sidecar samples
// the keys by type and memory. CommandBootstrap writes it next to the
// binary, so it is at KeysScriptPath.
const (
	KeysScript     = "keys.lua"
	KeysScriptPath = ControllerDir + "/" + KeysScript
)

// DataDir is where the operator mounts the volume of the instance.
const DataDir = "/data"

// CertificatesDir is where the operator mounts the TLS Secret (tls.crt,
// tls.key, ca.crt) of the Instance Manager API.
const CertificatesDir = "/certificates"

// TLSDir is where the operator mounts the TLS Secret of Redis: tls.crt and
// tls.key, the certificate Redis serves, ca.crt, its CA, and the files below.
const TLSDir = "/tls"

// CACertKey is the key of the CA certificate in the TLS Secrets the operator
// writes, of Redis and of the Instance Manager API, next to corev1.TLSCertKey
// and corev1.TLSPrivateKeyKey.
const CACertKey = "ca.crt"

// Files of the TLS Secret of Redis besides tls.crt, tls.key and ca.crt.
const (
	// TLSReplicationCert and TLSReplicationKey are the certificate a replica
	// shows the primary, which may ask for one (tls-auth-clients).
	TLSReplicationCert = "replication.crt"
	TLSReplicationKey  = "replication.key"
	// TLSTrustedCAs holds every CA Redis trusts: of the server certificate,
	// which replicas verify the primary with, and of the client certificates.
	TLSTrustedCAs = "trusted.crt"
)

// InternalAuthDir is where the operator mounts the Secret with the passwords
// of the internal users.
const InternalAuthDir = "/internal-auth"

// The internal users of Redis and the keys of their passwords in the Secret.
const (
	OperatorUser           = "_operator"
	ReplicationUser        = "_replication"
	OperatorPasswordKey    = "operator-password"
	ReplicationPasswordKey = "replication-password"
)
