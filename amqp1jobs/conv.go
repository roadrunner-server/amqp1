package amqp1jobs

import (
	"log/slog"
	"strconv"
	"time"

	"github.com/Azure/go-amqp"
	"github.com/roadrunner-server/api-plugins/v6/jobs"
)

func isRRTransportKey(key string) bool {
	switch key {
	case jobs.RRID, jobs.RRJob, jobs.RRHeaders, jobs.RRPipeline, jobs.RRDelay, jobs.RRPriority, jobs.RRAutoAck:
		return true
	default:
		return false
	}
}

func convApplicationProperties(props map[string]any, log *slog.Logger) map[string][]string {
	if len(props) == 0 {
		return nil
	}

	var ret map[string][]string
	for k, v := range props {
		if isRRTransportKey(k) || v == nil {
			continue
		}

		str, ok := formatPropertyValue(v)
		if !ok {
			if log != nil {
				log.Warn("unknown application property type", "key", k, "value", v)
			}
			continue
		}

		if ret == nil {
			ret = make(map[string][]string, len(props))
		}
		ret[k] = []string{str}
	}

	return ret
}

func formatPropertyValue(v any) (string, bool) {
	switch val := v.(type) {
	case bool:
		return strconv.FormatBool(val), true
	case int:
		return strconv.Itoa(val), true
	case int8:
		return strconv.Itoa(int(val)), true
	case int16:
		return strconv.Itoa(int(val)), true
	case int32:
		return strconv.Itoa(int(val)), true
	case int64:
		return strconv.FormatInt(val, 10), true
	case uint:
		return strconv.FormatUint(uint64(val), 10), true
	case uint8:
		return strconv.FormatUint(uint64(val), 10), true
	case uint16:
		return strconv.FormatUint(uint64(val), 10), true
	case uint32:
		return strconv.FormatUint(uint64(val), 10), true
	case uint64:
		return strconv.FormatUint(val, 10), true
	case float32:
		return strconv.FormatFloat(float64(val), 'g', -1, 32), true
	case float64:
		return strconv.FormatFloat(val, 'g', -1, 64), true
	case string:
		return val, true
	case amqp.Symbol:
		return string(val), true
	case []byte:
		return string(val), true
	case time.Time:
		return val.Format(time.RFC3339), true
	case amqp.UUID:
		return val.String(), true
	default:
		return "", false
	}
}
