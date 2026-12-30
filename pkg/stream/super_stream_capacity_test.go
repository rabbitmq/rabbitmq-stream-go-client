package stream

import (
	"strings"
	"testing"
)

func TestDeclareSuperStreamReturnsByteCapacityError(t *testing.T) {
	invalid := ByteCapacity{}.From("10XB")
	tests := map[string]SuperStreamOptions{
		"partitions max length":   NewPartitionsOptions(1).SetMaxLengthBytes(invalid),
		"partitions segment size": NewPartitionsOptions(1).SetMaxSegmentSizeBytes(invalid),
		"bindings max length":     NewBindingsOptions([]string{"a"}).SetMaxLengthBytes(invalid),
		"bindings segment size":   NewBindingsOptions([]string{"a"}).SetMaxSegmentSizeBytes(invalid),
	}

	// The options are rejected before anything is written, so no broker is needed.
	client := newClient(connectionParameters{})
	client.availableFeatures.is313OrMore = true

	for name, options := range tests {
		err := client.DeclareSuperStream("invoices", options)
		if err == nil || !strings.Contains(err.Error(), "Invalid unit size format") {
			t.Errorf("%s: got error %v", name, err)
		}
	}
}
