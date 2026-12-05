package imapi

import (
	"flag"
	"testing"
)

// TestOptionsRoundTrip checks that BindFlags reads back what Args writes:
// the operator builds the command line, the Pod parses it.
func TestOptionsRoundTrip(t *testing.T) {
	for _, want := range []Options{
		{Instance: "cache", Databases: 16, IOThreads: 1, TLSClientAuth: "none"},
		{Instance: "store-1", Databases: 4, IOThreads: 2, DefaultUser: true, Cluster: true, TLS: true, TLSClientAuth: "required"},
	} {
		args := want.Args()
		if args[0] != CommandInstance || args[1] != "run" {
			t.Fatalf("Args() = %v, want it to start with %q run", args, CommandInstance)
		}
		var got Options
		fs := flag.NewFlagSet("instance run", flag.ContinueOnError)
		got.BindFlags(fs)
		if err := fs.Parse(args[2:]); err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Errorf("BindFlags read %+v from %v, want %+v", got, args, want)
		}
	}
}
