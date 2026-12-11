package amqp1jobs

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestHeaderCarrier(t *testing.T) {
	tests := []struct {
		name      string
		carrier   headerCarrier
		op        func(c headerCarrier)
		lookupKey string
		wantVal   string
		wantKeys  []string
	}{
		{
			name:      "nil carrier returns empty string",
			carrier:   nil,
			lookupKey: "traceparent",
			wantVal:   "",
		},
		{
			name:      "canonical MIME key takes precedence over lowercase variant",
			carrier:   headerCarrier{"traceparent": {"lower"}, "Traceparent": {"canonical"}},
			lookupKey: "traceparent",
			wantVal:   "canonical",
			wantKeys:  []string{"traceparent", "Traceparent"},
		},
		{
			name:      "case insensitive fallback match",
			carrier:   headerCarrier{"Uber-Trace-ID": {"abc:1:0:1"}},
			lookupKey: "uber-trace-id",
			wantVal:   "abc:1:0:1",
			wantKeys:  []string{"Uber-Trace-ID"},
		},
		{
			name:    "set removes all case variants",
			carrier: headerCarrier{"Traceparent": {"old1"}, "TRACEPARENT": {"old2"}, "other": {"keep"}},
			op: func(c headerCarrier) {
				c.Set("traceparent", "new-val")
			},
			lookupKey: "Traceparent",
			wantVal:   "new-val",
			wantKeys:  []string{"other", "traceparent"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.op != nil {
				tc.op(tc.carrier)
			}
			require.Equal(t, tc.wantVal, tc.carrier.Get(tc.lookupKey))
			if tc.wantKeys != nil {
				require.ElementsMatch(t, tc.wantKeys, tc.carrier.Keys())
			}
		})
	}
}
