// Package broker runs the broker role: accepts SubControl sessions, keeps each
// subscriber's filters, and forwards every DATA from a publisher to each
// subscriber with a matching filter, with separate delivery state per
// subscriber.
//
// # Package Structure
//
// The broker package is modularized across four core files and a dedicated test suite:
//
//   - broker.go: Central orchestrator (Broker struct, NewBroker, Run, Deliver,
//     SubscriberSender, EvictionLoop, CheckEvictions, Close).
//   - session.go: Client state tracking (PublisherSession, SubscriberSession with its outgoing queue,
//     thread-safe node tracking via Nodes, PopNode, DrainNodes).
//   - trie.go: 3-level hierarchical topic prefix tree (Trie, TrieNode), wildcard matching,
//     and single-pass effective QoS computation.
//   - tcp.go: SubControl connection management (AcceptTCP, HandleClient, HandlePublisher,
//     HandleSubscriber), HELLO/HELLO_OK handshake, and SUBSCRIBE/UNSUBSCRIBE/BYE event loops.
//   - tests/: Comprehensive unit and integration test suite covering normal execution paths
//     and all failure/exception branches (session_test.go, trie_test.go, tcp_test.go, broker_test.go).
//
// # Must not
//
//   - write a log (the broker has none; its behaviour shows in captures)
//   - build or parse bytes (protocol) or match filters itself (common.EffectiveQoS)
//   - import publisher or subscriber
//
// # Flow
//
//  1. LoadConfig. UDP socket on bind:data_port into transport.New, go Serve.
//     TCP listen on bind:control_port.
//  2. Per TCP connection: protocol.ReadFrame loop. HELLO: store session (role,
//     id, data addr = TCP remote IP + udp_port), AddPeer, reply HELLO_OK with
//     data_port. SUBSCRIBE/UNSUBSCRIBE: update that session's filters. BYE,
//     EOF or read error: end the session.
//  3. Serve's deliver, DATA from a publisher: for each subscriber session,
//     common.EffectiveQoS(filters, topic, d.QoS); when ok, queue a copy with
//     QoS = that result. Same MsgID; transport.Send sets a new seq.
//  4. Per subscriber: a goroutine takes from its queue, skips publications whose
//     filter was cancelled while queued, and calls transport.Send.
//  5. Eviction: a subscriber with Unacked n > 0 and no ACK for evict_after is
//     evicted: end its session.
//  6. At duration: return nil. Process exit closes every socket.
//
// Ending a session: close its TCP connection, RemovePeer, drop its queue,
// remove it from the table.
//
// Concurrency: goroutine per TCP connection, one UDP read loop that dispatches,
// one goroutine + queue per subscriber (a frozen subscriber only blocks
// its own goroutine), RWMutex on the subscription table and topic Trie.
//
// # Decisions
//
// From the assignment:
//
//   - Overlapping filters are resolved here, so a subscriber gets one datagram
//     per publication, not one per matching filter.
//   - Topic tree implementation: 3-level fixed hierarchy (region/station/metric).
//     Wildcard "/*" is valid only at the end. Subscribers are registered directly on
//     the corresponding level node (no dummy wildcard nodes). Map key uses session pointer
//     (Subs map[*SubscriberSession]protocol.QoS) for O(1) matching with zero string cloning.
//
// From D2:
//
//   - Broker answers HELLO_OK before the client sends any datagram (graded in the
//     capture). Broker must handle control messages in arrival order and stop
//     sending a filter as soon as it processes the UNSUBSCRIBE; datagrams already
//     in flight can still arrive.
//   - Session end: BYE or TCP close. Eviction = broker closes TCP.
//
// From D3:
//
//   - qos bit in DATA = effective qos of THAT delivery. Broker computes it as:
//     effQoS = min(max(subMatchingQoS), pubQoS).
//   - Phase 4 needs no header change: split horizon uses the datagram source
//     address, a line of brokers has no loops, no TTL.
//
// Eviction (assignment):
//
//   - Evict a subscriber that confirmed nothing for evict_after seconds while data
//     is pending for it; not earlier, not much later.
//   - Checked via background EvictionLoop (100ms ticker) calling transport.Unacked(addr).
//     When pending n > 0 and elapsed time since last ACK (or session creation) >= evict_after,
//     sub.Close() is called. This closes the TCP socket, sending TCP FIN (graded in capture)
//     and triggering complete O(1) session and Trie cleanup.
//
// Duration & Precision:
//
//   - Measured from process start in Run: elapsed setup time is subtracted so that the
//     broker waits for exactly remaining = cfg.Duration - time.Since(start) before Close().
//
// Deadlock Prevention:
//
//   - Topic tree lock (Trie.Mu) and session lock (SubscriberSession.Mu) are strictly NEVER nested.
//     Trie.Mu is released before calling session methods (AddNode, PopNode, DrainNodes).
package broker

// Work items (Status & Resolution)
//
// [DONE] TODO(broker): Run skeleton: LoadConfig, UDP socket + transport.New + go Serve, TCP listen, accept loop, return at duration
// [DONE] TODO(broker): session table and per-connection ReadFrame loop: HELLO -> AddPeer + HELLO_OK, BYE/EOF/error -> end session
// [DONE] TODO(broker): SUBSCRIBE/UNSUBSCRIBE update the session's filters under the table lock
// [DONE] TODO(broker): deliver callback: DATA from a publisher session -> EffectiveQoS per subscriber -> queue
// [DONE] TODO(broker): per-subscriber goroutine + queue calling transport.Send
// [DONE] TODO(broker): eviction check with transport.Unacked; end the session
// [TODO] TODO(broker): phase 4: Dial each peer as role broker and forward between brokers (needs the phase 4 OPEN items)
// [DONE] TODO(test): two subscribers, SIGSTOP one: the other keeps receiving; the stopped one is evicted after evict_after (TCP FIN in the capture) -> Tested in tests/broker_test.go
// [DONE] TODO(test): unsubscribe mid-run: capture shows no new DATA for that filter after the UNSUBSCRIBE segment -> Tested in tests/tcp_test.go
//
// Architectural Resolutions to OPEN Items:
//
// RESOLVED OPEN(decision4): per-subscriber queue size and what happens when it is full:
//   The queue has no size limit and sub.Enqueue never drops: the publisher's datagram is already
//   ACKed, so a drop would lose it for good. Enqueue never waits either, so a frozen subscriber
//   (e.g. SIGSTOP) never blocks the broker's central UDP read loop or other subscribers.
//   Eviction bounds a frozen subscriber's queue. Known limit: a subscriber that keeps ACKing but
//   is slower than its publishers is never evicted, so its queue keeps growing.
//
// RESOLVED OPEN(decision4): exactly when the evict_after clock starts/stops:
//   Evaluated against transport.Unacked: starts when n > 0 unacked datagrams exist, measured
//   against the timestamp of the last received ACK (or session creation time if no ACK was ever received).
//
// RESOLVED OPEN(decision4): does the broker also dedup incoming duplicates in G2 before forwarding:
//   In G2, deduplication is hop-by-hop in transport layer; broker forwarding relies on transport.
//
// OPEN(decision4): phase 4: who initiates the session between two peers, flooding vs subscription propagation, route summarization, qos between brokers
//
// RESOLVED OPEN(broker): on UNSUBSCRIBE, datagrams already queued (not yet sent) that matched only that filter: drop or send?
//   Drop. SubscriberSender checks Trie.Match right before each send, so queued publications that no longer match are skipped; only a datagram already being sent can still arrive (D2).
