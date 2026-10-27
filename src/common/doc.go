// Package common parses the config file, writes the publication/delivery log,
// and matches topics against subscription filters.
//
// # Must not
//
//   - touch sockets or know about sessions
//   - import transport or any role package
//   - validate config content: the teacher confirmed it is always valid
//
// # API (planned)
//
//	// Config holds every key; a role reads only its own. Seconds become
//	// time.Duration.
//	type Config struct {
//	    Bind          string        // broker
//	    ControlPort   int           // broker
//	    DataPort      int           // broker
//	    BrokerControl string        // publisher, subscriber: "ip:port"
//	    Log           string        // publisher, subscriber: absolute path
//	    Duration      time.Duration // broker, subscriber
//	    StartAfter    time.Duration // publisher, counted from HELLO_OK
//	    Drain         time.Duration // publisher
//	    EvictAfter    time.Duration // broker
//	    Peers         []string      // broker, phase 4: "ip:port"
//	    Publish       []Flow        // publisher, file order
//	    Subscribe     []Sub         // subscriber, file order
//	    At            []At          // subscriber, file order
//	}
//	type Flow struct { Topic string; QoS protocol.QoS; Count int; Rate float64 }
//	type Sub struct { Filter string; QoS protocol.QoS }
//	type At struct { After time.Duration; Unsubscribe bool; Filter string; QoS protocol.QoS } // After counts from process start; QoS unused when Unsubscribe
//
//	// LoadConfig returns an error only for I/O.
//	func LoadConfig(path string) (Config, error)
//
//	// Write appends "<unix_ms> <id> <topic> <msgID>\n" in one f.Write on an
//	// *os.File (no bufio), so each line is in the kernel before Write returns
//	// and survives SIGKILL. Safe for concurrent use: os.File serialises Writes.
//	func OpenLog(path, id string) (*Log, error)
//	func (l *Log) Write(topic string, msgID uint32) error
//	func (l *Log) Close() error
//
//	// Match: topic equals filter, or filter ends in "/*" and topic starts with
//	// filter minus the "*". Topics always have 3 levels, so this is enough.
//	func Match(filter, topic string) bool
//
//	// EffectiveQoS returns the qos for delivering a publication on topic, sent
//	// by its publisher with qos flow, to one subscriber holding subs: the
//	// highest qos among matching filters, capped at flow. ok is false when no
//	// filter matches.
//	func EffectiveQoS(subs []Sub, topic string, flow protocol.QoS) (q protocol.QoS, ok bool)
//
// Clock: log timestamps are time.Now().UnixMilli(), wall clock, not time since
// start. No helper until a second caller needs one.
//
// # Formats (from the assignment)
//
// Config: lines `key = value`, `#` starts a comment to end of line. A value is
// a first term followed by `name=value` options:
//
//	publish   = <topic> qos=<1|2> count=<n> rate=<per second>   (fixed pace, not a cap)
//	subscribe = <filter> qos=<1|2>
//	at        = <seconds> subscribe=<filter> qos=<1|2>
//	at        = <seconds> unsubscribe=<filter>
//
// Keys once per role: bind, control_port, data_port (broker); broker_control,
// log (publisher, subscriber); duration (broker, subscriber); start_after,
// drain (publisher); evict_after (broker). Zero or more: peer, publish,
// subscribe, at. No defaults: every key is present.
//
// Topics: exactly 3 levels region/station/metric, no wildcard. Filters: a full
// topic, or a prefix ending in /* (north/station7/*, north/*); wildcard only at
// the end. Overlapping filters give ONE copy per publication with the
// strongest matching qos, never above the flow's qos.
//
// # Decisions
//
// From D3 (msg_id):
//
//	Logged as its decimal string.
package common

// Work items
//
// TODO(common): LoadConfig line handling: strip "#" comments, split on the first "=", trim, collect repeated keys in file order
// TODO(common): LoadConfig values: first term + name=value options for publish/subscribe/at; seconds and rate with strconv.ParseFloat (accepts 2 and 2.5)
// TODO(common): test LoadConfig with the three example configs from the assignment (Figura 4)
// TODO(common): write OpenLog, Write, Close
// TODO(common): write Match and EffectiveQoS; table test: full topic, station/*, region/*, non-matching region, overlapping filters with mixed qos, flow qos 1 capping a qos 2 filter
//
// OPEN(common): log file that already exists: truncate (O_TRUNC) or append (O_APPEND)?
// OPEN(common): data structure for matching at the broker (scan each subscriber's filters vs a trie); must be justified in the report
