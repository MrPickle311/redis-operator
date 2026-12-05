package imapi

import (
	"crypto/sha256"
	"fmt"
)

// ACLSecretKey is the key of the Secret <instance>-acl that holds the users
// of RedisUsers, one line per user in the format of a Redis ACL file:
// "user <name> on #<sha256 of the password> <rules>".
const ACLSecretKey = "users.acl"

// ACLSecretName returns the Secret with the users of RedisUsers, which the
// operator writes and every Instance Manager reads.
func ACLSecretName(instance string) string {
	return instance + "-acl"
}

// ACLDigest identifies a content of the Secret, so the operator can tell
// when every Instance Manager has applied it.
func ACLDigest(content []byte) string {
	return fmt.Sprintf("%x", sha256.Sum256(content))
}

// ReservedUsers are never touched by the sync: redis.conf defines them.
var ReservedUsers = []string{"default", OperatorUser, ReplicationUser}
