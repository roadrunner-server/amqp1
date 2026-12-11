package amqp1jobs

import (
	"bytes"
	"log/slog"
	"testing"
	"time"

	"github.com/Azure/go-amqp"
	"github.com/roadrunner-server/api-plugins/v6/jobs"
	"github.com/stretchr/testify/require"
)

func TestConvApplicationProperties(t *testing.T) {
	sampleUUID := amqp.UUID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	ts := time.Date(2026, 12, 11, 13, 0, 0, 0, time.UTC)

	tests := []struct {
		name     string
		props    map[string]any
		want     map[string][]string
		wantWarn string
	}{
		{
			name:  "nil map returns nil",
			props: nil,
			want:  nil,
		},
		{
			name: "only roadrunner transport keys returns nil",
			props: map[string]any{
				jobs.RRID:       "id",
				jobs.RRJob:      "job",
				jobs.RRHeaders:  []byte(`{}`),
				jobs.RRPipeline: "pipe",
				jobs.RRDelay:    int64(1),
				jobs.RRPriority: int64(5),
				jobs.RRAutoAck:  true,
			},
			want: nil,
		},
		{
			name: "nil property value is skipped",
			props: map[string]any{
				"empty": nil,
			},
			want: nil,
		},
		{
			name: "all OASIS simple types converted",
			props: map[string]any{
				"b":     true,
				"i":     int(-42),
				"i8":    int8(-8),
				"i16":   int16(-16),
				"i32":   int32(-32),
				"i64":   int64(-64),
				"u":     uint(7),
				"u8":    uint8(8),
				"u16":   uint16(16),
				"u32":   uint32(32),
				"u64":   uint64(64),
				"f32":   float32(1.5),
				"f64":   float64(2.25),
				"str":   "hello",
				"sym":   amqp.Symbol("sym-val"),
				"bytes": []byte("bin"),
				"time":  ts,
				"uuid":  sampleUUID,
			},
			want: map[string][]string{
				"b":     {"true"},
				"i":     {"-42"},
				"i8":    {"-8"},
				"i16":   {"-16"},
				"i32":   {"-32"},
				"i64":   {"-64"},
				"u":     {"7"},
				"u8":    {"8"},
				"u16":   {"16"},
				"u32":   {"32"},
				"u64":   {"64"},
				"f32":   {"1.5"},
				"f64":   {"2.25"},
				"str":   {"hello"},
				"sym":   {"sym-val"},
				"bytes": {"bin"},
				"time":  {"2026-12-11T13:00:00Z"},
				"uuid":  {sampleUUID.String()},
			},
		},
		{
			name: "unknown type logs warning and drops key",
			props: map[string]any{
				"valid":   "ok",
				"unknown": struct{}{},
			},
			want:     map[string][]string{"valid": {"ok"}},
			wantWarn: "unknown application property type",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			log := slog.New(slog.NewTextHandler(&buf, nil))

			got := convApplicationProperties(tc.props, log)
			require.Equal(t, tc.want, got)
			if tc.wantWarn != "" {
				require.Contains(t, buf.String(), tc.wantWarn)
			} else {
				require.Empty(t, buf.String())
			}
		})
	}
}
