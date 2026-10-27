// Package subscriber runs the subscriber (operations centre) role: opens a
// session with its broker, subscribes at start and at the `at` times, and logs
// each delivered publication. Run is the only export.
//
// # Must not
//
//   - send DATA
//   - match topics (the broker sends only what matches, one copy per publication)
//   - import broker or publisher
//
// # Flow
//
//  1. Record the process start time (for `at` and duration). LoadConfig,
//     OpenLog. UDP socket into transport.New, go Serve.
//     transport.Dial(broker_control, RoleSubscriber, id). SUBSCRIBE for each
//     `subscribe` entry.
//  2. Each `at` entry: time.AfterFunc(start + After - now) sends SUBSCRIBE or
//     UNSUBSCRIBE. Entries already due fire at once.
//  3. Serve's deliver: qos G1: Log.Write every time, duplicates included. qos
//     G2: Log.Write only the first time (topic, msg_id) is seen. Transport
//     has already ACKed either way.
//  4. At duration (from process start): send BYE, return nil.
//
// # Decisions
//
// From D2:
//
//	Subscriber sends its configured `subscribe` entries right after HELLO_OK.
//
// From D3:
//
//	Receiver dedups on (topic, msg_id) only if qos bit = 1.
//
// From the assignment: G1 never dedups, a retransmitted duplicate is logged
// twice. No ordering guarantee in either qos.
package subscriber

// Work items
//
// TODO(subscriber): Run skeleton: start time, LoadConfig, OpenLog, UDP socket + transport.New + go Serve, Dial, initial SUBSCRIBEs, BYE and return at duration
// TODO(subscriber): `at` scheduler with time.AfterFunc relative to process start
// TODO(subscriber): deliver: log G1 always, G2 through a seen-set keyed by (topic, msg_id)
// TODO(test): under loss, G1 logs show some duplicate (topic, msg_id) lines and G2 logs show none
//
// OPEN(decision4): where G2 dedup state lives and how it is bounded
// OPEN(subscriber): broker closes the TCP connection (eviction): return at once or wait for duration?
