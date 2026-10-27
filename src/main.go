// Command cc is the single binary behind run.sh. Package main builds into the
// executable; func main() is the entry point.
//
//	./run.sh broker|publisher|subscriber --id <id> --config <abs path>
//
// main reads the role from os.Args[1], parses --id and --config, and calls
// <role>.Run(id, configPath). Exit 2 on bad usage, 1 when Run returns an
// error, 0 otherwise. Processes have no UI and read no stdin; they end on their
// own at duration (broker, subscriber) or drain (publisher). Otherwise the test
// bench sends SIGTERM, then SIGKILL 5 s later.
//
// # Build (run.sh)
//
// run.sh builds src/ into bin/cc (under /tmp if the checkout is not writable)
// when the binary is missing or any file under src/ is newer, then execs it.
// Three run.sh started at once build once: one takes the lock and builds to a
// temp file then mv's it; the others wait, re-check and skip. LF endings, +x,
// works from any cwd. GOTOOLCHAIN=local: the grader has no network, and the
// code uses the standard library only. Never setsid or background anything:
// the bench sends SIGSTOP/SIGCONT to the process group.
//
// # Packages
//
//	protocol  <-  transport, common  <-  broker, publisher, subscriber  <-  main
//
// Arrows point at the importer. The three roles never import each other;
// shared code goes in transport or common. Go rejects import cycles at build
// time. Phases: 1 contract + first publication; 2 G1 under loss + eviction
// (interim delivery needs 1 and 2); 3 several subscribers, G2, fan-out,
// filters; 4 multi-broker.
package main

// Work items
//
// TODO(run.sh): replace flock with a mkdir lock (flock is not guaranteed on the grader); keep the build-to-temp + mv and the re-check after taking the lock
// TODO(test): script that builds the CORE topology: 4 routers in a ring, 5 LANs, addresses and links from the assignment tables
// TODO(test): config files for the phase 1-3 nodes (broker1, pub1-3, sub1-6) with absolute log paths
// TODO(test): contract check: delete bin/, start the three roles at once from another directory, one build, all three run and exit on their own
// TODO(test): log checker script: every (topic, msg_id) in the publisher logs is in each matching subscriber log; no duplicates in G2 logs
// TODO(test): loss on L1 (CORE link loss) and a burst run (high count and rate) with Wireshark captures
// TODO(report): sequence diagrams with field values: HELLO/HELLO_OK/SUBSCRIBE, DATA/ACK, a loss and its retransmission
// TODO(report): test section from the captures: TCP session before the first datagram, retransmissions, no datagrams to non-subscribers or after UNSUBSCRIBE, datagrams per delivery with overlapping filters
//
// OPEN(run.sh): a build killed while holding the mkdir lock leaves the directory behind (flock was released by the kernel): how do later runs detect a stale lock?
// OPEN(main): handle SIGTERM (e.g. send BYE) or keep the default action? Log lines are already on disk either way

import (
	"errors"
	"flag"
	"fmt"
	"os"

	// Our own packages: import path = module name (src/go.mod) + directory.
	"cc/broker"
	"cc/publisher"
	"cc/subscriber"
)

const usage = `usage:
  cc broker     --id <id> --config <absolute path>
  cc publisher  --id <id> --config <absolute path>
  cc subscriber --id <id> --config <absolute path>`

// roles maps each subcommand to its package's Run. Functions are values in Go,
// so they can be stored in a map; all three share the type
// func(id, configPath string) error.
var roles = map[string]func(id, configPath string) error{
	"broker":     broker.Run,
	"publisher":  publisher.Run,
	"subscriber": subscriber.Run,
}

func main() {
	// os.Args is the full command line as a []string (a slice): os.Args[0] is
	// the program path, so the subcommand is os.Args[1]. args[1:] is a
	// sub-slice that drops the first element.
	role, id, configPath, err := parseArgs(os.Args[1:])
	if err != nil {
		if !errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(os.Stderr, "cc:", err)
		}
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(2) // conventional exit code for bad command-line usage
	}

	if err := roles[role](id, configPath); err != nil {
		fmt.Fprintf(os.Stderr, "cc: %s %s: %v\n", role, id, err)
		os.Exit(1)
	}
}

// parseArgs validates "<role> --id <id> --config <path>" and returns its parts.
// Go functions can return several values; by convention the error is last.
func parseArgs(args []string) (role, id, configPath string, err error) {
	if len(args) == 0 {
		return "", "", "", errors.New("missing role")
	}
	role = args[0]
	// The "comma ok" idiom: a map lookup returns the value and whether the key
	// was present.
	if _, ok := roles[role]; !ok {
		return "", "", "", fmt.Errorf("unknown role %q", role)
	}

	// The flag package parses options. A FlagSet is an independent parser, so
	// we can parse only the arguments after the subcommand. ContinueOnError
	// makes Parse return an error instead of exiting, so main decides the exit
	// code. Go's flag package accepts both -id and --id.
	fs := flag.NewFlagSet(role, flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	fs.Usage = func() {} // main prints our own usage text
	// fs.String registers an option and returns a *string (a pointer) that
	// Parse fills in; *idFlag reads the value it points to.
	idFlag := fs.String("id", "", "process identifier")
	configFlag := fs.String("config", "", "absolute path to the configuration file")
	if err := fs.Parse(args[1:]); err != nil {
		return "", "", "", err
	}

	switch {
	case fs.NArg() > 0:
		return "", "", "", fmt.Errorf("unexpected argument %q", fs.Arg(0))
	case *idFlag == "":
		return "", "", "", errors.New("missing --id")
	case *configFlag == "":
		return "", "", "", errors.New("missing --config")
	}
	return role, *idFlag, *configFlag, nil
}
