// Package broker runs the broker role: accepts SubControl sessions, keeps each
// subscriber's filters, and forwards every DATA from a publisher to each
// subscriber with a matching filter, with separate delivery state per
// subscriber.
//
// # Must not
//
//   - write a log (the broker has none; its behaviour shows in captures)
//   - build or parse bytes (protocol)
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
//  3. Serve's deliver, DATA: Trie.Match returns each matching subscriber with
//     its effective qos; queue a copy with QoS = that result. Same MsgID;
//     transport.Send sets a new seq.
//  4. Per subscriber: a goroutine takes from its queue, skips publications whose
//     filter was cancelled while queued, and calls transport.Send.
//  5. Eviction: a subscriber with Unacked n > 0 and no ACK for evict_after is
//     evicted: end its session.
//  6. At duration (from process start): Close ends every session and closes
//     the sockets, then Run returns nil.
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
//   - Topic trie with the fixed 3 levels region/station/metric. A filter's
//     subscribers sit on the node of the filter without its "/*", so Match
//     walks at most 3 nodes and collects every subscriber on the way.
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
// Eviction (assignment: after evict_after without any confirmation while
// data is pending, not earlier, not much later):
//
//   - EvictionLoop checks every 100 ms. A subscriber with Unacked n > 0 and
//     no ACK for evict_after (counted from AddPeer if it never ACKed) gets
//     sub.Close: the TCP FIN shows in the capture, and HandleSubscriber
//     removes the session, its filters and its queue.
//
// Queue:
//
//   - No size limit, and Enqueue never drops or waits: the publisher's
//     datagram is already ACKed, so a drop would lose it for good, and a
//     frozen subscriber must not stall the UDP read loop. Eviction bounds a
//     frozen subscriber's queue.
//   - On UNSUBSCRIBE, SubscriberSender re-checks Trie.Match before each send,
//     so queued publications that no longer match are skipped; only a
//     datagram already sent can still arrive.
//
// Duplicates:
//
//   - The broker does not dedup. A publisher's retransmission (its ACK was
//     lost) is forwarded again; in G2 the subscriber drops it, in G1 it is
//     logged twice, as the assignment requires.
//
// Locks:
//
//   - Trie.mu and SubscriberSession.mu are never held together: the trie
//     lock is released before AddNode, and PopNode/DrainNodes return before
//     it is taken.
package broker

// Work items
//
// TODO(broker): eviction clock counts from the last ACK, so a subscriber idle longer than evict_after can be evicted on its next datagram; needs transport to report when the oldest pending datagram was sent
// TODO(broker): retries give up after 5 x 200 ms, well before evict_after, so a subscriber frozen for less than evict_after loses data
// TODO(broker): SubscriberSender exits on any Send error and leaves the session registered
// TODO(broker): a second session with the same id replaces the first, and the first one's cleanup then deletes it
// TODO(broker): Deliver does not check that the sender is a publisher
// TODO(broker): phase 4: Dial each peer as role broker and forward between brokers
// TODO(report): justify the topic trie over scanning each subscriber's filters
// TODO(test): two subscribers, SIGSTOP one: the other keeps receiving; the stopped one is evicted after evict_after (TCP FIN in the capture)
// TODO(test): unsubscribe mid-run: capture shows no new DATA for that filter after the UNSUBSCRIBE segment
//
// OPEN(broker): a subscriber that keeps ACKing but is slower than its publishers is never evicted, so its queue keeps growing
// OPEN(decision4): phase 4: who initiates the session between two peers, flooding vs subscription propagation, route summarization, qos between brokers
