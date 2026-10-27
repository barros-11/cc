// Package broker runs the broker role: accepts SubControl sessions, keeps each
// subscriber's filters, and forwards every DATA from a publisher to each
// subscriber with a matching filter, with separate delivery state per
// subscriber. Run is the only export.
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
//  4. Per subscriber: a goroutine takes from its queue and calls transport.Send.
//  5. Eviction: a subscriber with Unacked n > 0 and no ACK for evict_after is
//     evicted: end its session.
//  6. At duration: return nil. Process exit closes every socket.
//
// Ending a session: close its TCP connection, RemovePeer, drop its queue,
// remove it from the table.
//
// Concurrency (planned, not final): goroutine per TCP connection, one UDP read
// loop that dispatches, one goroutine + buffered channel per subscriber (a
// frozen subscriber only blocks its own goroutine), RWMutex on the
// subscription table.
//
// # Decisions
//
// From the assignment: overlapping filters are resolved here, so a subscriber
// gets one datagram per publication, not one per matching filter.
//
// From D2:
//
//	Broker answers HELLO_OK before the client sends any datagram (graded in the
//	capture). Broker must handle control messages in arrival order and stop
//	sending a filter as soon as it processes the UNSUBSCRIBE; datagrams already
//	in flight can still arrive.
//	Session end: BYE or TCP close. Eviction = broker closes TCP.
//
// From D3:
//
//   - qos bit in DATA = effective qos of THAT delivery. Broker computes it.
//   - Phase 4 needs no header change: split horizon uses the datagram source
//     address, a line of brokers has no loops, no TTL.
//
// Eviction (assignment): evict a subscriber that confirmed nothing for
// evict_after seconds while data is pending for it; not earlier, not much
// later.
package broker

// Work items
//
// TODO(broker): Run skeleton: LoadConfig, UDP socket + transport.New + go Serve, TCP listen, accept loop, return at duration
// TODO(broker): session table and per-connection ReadFrame loop: HELLO -> AddPeer + HELLO_OK, BYE/EOF/error -> end session
// TODO(broker): SUBSCRIBE/UNSUBSCRIBE update the session's filters under the table lock
// TODO(broker): deliver callback: DATA from a publisher session -> EffectiveQoS per subscriber -> queue
// TODO(broker): per-subscriber goroutine + buffered channel calling transport.Send
// TODO(broker): eviction check with transport.Unacked; end the session
// TODO(broker): phase 4: Dial each peer as role broker and forward between brokers (needs the phase 4 OPEN items)
// TODO(test): two subscribers, SIGSTOP one: the other keeps receiving; the stopped one is evicted after evict_after (TCP FIN in the capture)
// TODO(test): unsubscribe mid-run: capture shows no new DATA for that filter after the UNSUBSCRIBE segment
//
// OPEN(decision4): per-subscriber queue size and what happens when it is full
// OPEN(decision4): exactly when the evict_after clock starts/stops
// OPEN(decision4): does the broker also dedup incoming duplicates in G2 before forwarding
// OPEN(decision4): phase 4: who initiates the session between two peers, flooding vs subscription propagation, route summarization, qos between brokers
// OPEN(broker): on UNSUBSCRIBE, datagrams already queued (not yet sent) that matched only that filter: drop or send?
