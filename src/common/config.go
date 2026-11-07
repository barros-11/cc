package common

import (
	"math"
	"os"
	"strconv"
	"strings"
	"time"

	"cc/protocol"
)

// Config holds every key; a role reads only its own. Seconds become
// time.Duration.
type Config struct {
	Bind          string        // broker
	ControlPort   int           // broker
	DataPort      int           // broker
	BrokerControl string        // publisher, subscriber: "ip:port"
	Log           string        // publisher, subscriber: absolute path
	Duration      time.Duration // broker, subscriber
	StartAfter    time.Duration // publisher, counted from HELLO_OK
	Drain         time.Duration // publisher
	EvictAfter    time.Duration // broker
	Peers         []string      // broker, phase 4: "ip:port"
	Publish       []Flow        // publisher, file order
	Subscribe     []Sub         // subscriber, file order
	At            []At          // subscriber, file order
}

// Flow is one publish key: count messages at rate per second.
type Flow struct {
	Topic string
	QoS   protocol.QoS
	Count int
	Rate  float64
}

// Sub is one subscribe key, applied at start.
type Sub struct {
	Filter string
	QoS    protocol.QoS
}

// At is a timed action. After counts from process start; QoS is unused when
// Unsubscribe.
type At struct {
	After       time.Duration
	Unsubscribe bool
	Filter      string
	QoS         protocol.QoS
}

// LoadConfig returns an error only for I/O: the content is always valid, so a
// line or option it cannot parse is skipped or left at its zero value.
func LoadConfig(path string) (Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return Config{}, err
	}

	var c Config
	for _, line := range strings.Split(string(data), "\n") {
		if i := strings.IndexByte(line, '#'); i >= 0 {
			line = line[:i]
		}
		key, value, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		key, value = strings.TrimSpace(key), strings.TrimSpace(value)
		term, opts := splitValue(value)

		switch key {
		case "bind":
			c.Bind = term
		case "control_port":
			c.ControlPort = atoi(term)
		case "data_port":
			c.DataPort = atoi(term)
		case "broker_control":
			c.BrokerControl = term
		case "log":
			c.Log = term
		case "duration":
			c.Duration = seconds(term)
		case "start_after":
			c.StartAfter = seconds(term)
		case "drain":
			c.Drain = seconds(term)
		case "evict_after":
			c.EvictAfter = seconds(term)
		case "peer":
			c.Peers = append(c.Peers, term)
		case "publish":
			rate, _ := strconv.ParseFloat(opts["rate"], 64)
			c.Publish = append(c.Publish, Flow{
				Topic: term,
				QoS:   qos(opts["qos"]),
				Count: atoi(opts["count"]),
				Rate:  rate,
			})
		case "subscribe":
			c.Subscribe = append(c.Subscribe, Sub{Filter: term, QoS: qos(opts["qos"])})
		case "at":
			a := At{After: seconds(term)}
			if f, ok := opts["unsubscribe"]; ok {
				a.Unsubscribe, a.Filter = true, f
			} else {
				a.Filter, a.QoS = opts["subscribe"], qos(opts["qos"])
			}
			c.At = append(c.At, a)
		}
	}
	return c, nil
}

// splitValue splits "<term> name=value name=value" into the first term and its
// options.
func splitValue(v string) (term string, opts map[string]string) {
	fields := strings.Fields(v)
	if len(fields) == 0 {
		return "", nil
	}
	opts = make(map[string]string, len(fields)-1)
	for _, f := range fields[1:] {
		name, val, _ := strings.Cut(f, "=")
		opts[name] = val
	}
	return fields[0], opts
}

func atoi(s string) int {
	n, _ := strconv.Atoi(s)
	return n
}

// seconds accepts "2" and "2.5". It rounds: plain conversion truncates, so
// "1.001" would come out one nanosecond short.
func seconds(s string) time.Duration {
	f, _ := strconv.ParseFloat(s, 64)
	return time.Duration(math.Round(f * float64(time.Second)))
}

func qos(s string) protocol.QoS {
	return protocol.QoS(atoi(s))
}
