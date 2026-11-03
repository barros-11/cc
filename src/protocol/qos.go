package protocol

// QoS holds the config value: G1 = 1, G2 = 2. Only this package converts to and
// from the wire bit (bit = qos - 1), so no other code sees 0/1.
type QoS uint8

const G1, G2 QoS = 1, 2

// packType puts the logical type in bits 7..1 and the qos bit in bit 0.
// Messages without qos pass 0, which writes bit 0.
func packType(t uint8, q QoS) byte {
	var bit byte
	if q == G2 {
		bit = 1
	}
	return t<<1 | bit
}

func unpackType(b byte) (t uint8, q QoS) { return b >> 1, QoS(b&1) + 1 }
