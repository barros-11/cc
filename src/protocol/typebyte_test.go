package protocol

import "testing"

// TestPackTypeByteKnownBytes checks against bytes worked out by hand, which a round trip alone cannot.
func TestPackTypeByteKnownBytes(t *testing.T) {
	testCases := []struct {
		name        string
		messageType uint8
		role        Role
		qos         QoS
		want        byte
	}{
		{"HELLO publisher", 1, RolePublisher, noQoS, 0x12},
		{"HELLO subscriber", 1, RoleSubscriber, noQoS, 0x14},
		{"HELLO broker", 1, RoleBroker, noQoS, 0x16},
		{"SUBSCRIBE G1", 3, noRole, G1, 0x30},
		{"SUBSCRIBE G2", 3, noRole, G2, 0x31},
		{"BYE", 5, noRole, noQoS, 0x50},
		{"highest type, every flag", 15, RoleBroker, G2, 0xF7},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			got := packTypeByte(testCase.messageType, testCase.role, testCase.qos)
			if got != testCase.want {
				t.Errorf("packTypeByte(%d, %d, G%d) = %#02x, want %#02x",
					testCase.messageType, testCase.role, testCase.qos, got, testCase.want)
			}
		})
	}
}

func TestPackUnpackTypeByteRoundTrip(t *testing.T) {
	for messageType := 0; messageType <= 15; messageType++ {
		for _, role := range []Role{noRole, RolePublisher, RoleSubscriber, RoleBroker} {
			for _, qos := range []QoS{G1, G2} {
				gotType, gotRole, gotQoS := unpackTypeByte(packTypeByte(uint8(messageType), role, qos))
				if gotType != uint8(messageType) || gotRole != role || gotQoS != qos {
					t.Errorf("round trip of (%d, %d, G%d) gave (%d, %d, G%d)",
						messageType, role, qos, gotType, gotRole, gotQoS)
				}
			}
		}
	}
}
