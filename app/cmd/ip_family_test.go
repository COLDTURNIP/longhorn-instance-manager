package cmd

import (
	"testing"

	commonnet "github.com/longhorn/go-common-libs/net"
)

// TestIPFamilyFlagValues covers the values that the daemon accepts for
// --ip-family. The start command parses the flag with commonnet.ParseIPFamily.
func TestIPFamilyFlagValues(t *testing.T) {
	tests := []struct {
		name   string
		value  string
		family commonnet.IPFamily
		valid  bool
	}{
		{name: "empty", value: "", family: commonnet.IPFamilyUnspecified, valid: true},
		{name: "ipv4", value: "ipv4", family: commonnet.IPFamilyIPv4, valid: true},
		{name: "ipv6", value: "ipv6", family: commonnet.IPFamilyIPv6, valid: true},
		{name: "mixed case ipv4", value: "IPv4", family: commonnet.IPFamilyIPv4, valid: true},
		{name: "upper case ipv6", value: "IPV6", family: commonnet.IPFamilyIPv6, valid: true},
		{name: "unknown", value: "ipv3", valid: false},
		{name: "dual stack", value: "ipv4,ipv6", valid: false},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			family, err := commonnet.ParseIPFamily(test.value)
			if test.valid {
				if err != nil {
					t.Fatalf("ParseIPFamily(%q) returned an error: %v", test.value, err)
				}
				if family != test.family {
					t.Fatalf("ParseIPFamily(%q) = %q, want %q", test.value, family, test.family)
				}
				return
			}

			if err == nil {
				t.Fatalf("ParseIPFamily(%q) succeeded, want an error", test.value)
			}
			if family != commonnet.IPFamilyUnspecified {
				t.Fatalf("ParseIPFamily(%q) returned family %q on error", test.value, family)
			}
		})
	}
}
