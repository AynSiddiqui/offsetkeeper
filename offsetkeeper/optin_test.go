package offsetkeeper

import (
	"strings"
	"testing"
	"time"

	"github.com/AynSiddiqui/offsetkeeper/internal/testenv"
)

// ByPartition streams only when Config.PartitionWindow is set. With it 0 the
// Run keeps the 4771058 batch behaviour: no handler cap, and MaxConcurrency,
// DrainTimeout and Progress are rejected, because the batch path has none of
// them. ByKey is unchanged: it streams by default and keeps the default cap of
// 64.
func TestByPartitionOptInValidation(t *testing.T) {
	for name, tc := range map[string]struct {
		order      Ordering
		window     int
		maxConc    int
		drain      time.Duration
		progress   bool
		wantErr    string // substring of the expected error; "" means it must pass
		wantMaxCon int    // the MaxConcurrency withDefaults leaves
	}{
		"batch by default":              {order: ByPartition, wantMaxCon: 0},
		"batch rejects a handler cap":   {order: ByPartition, maxConc: 1, wantErr: "MaxConcurrency"},
		"batch rejects a drain timeout": {order: ByPartition, drain: time.Second, wantErr: "DrainTimeout"},
		"batch rejects Progress":        {order: ByPartition, progress: true, wantErr: "Progress"},
		"streaming needs no cap":        {order: ByPartition, window: 1000, wantMaxCon: 0},
		"streaming honors a cap":        {order: ByPartition, window: 1000, maxConc: 8, drain: time.Second, wantMaxCon: 8},
		"streaming keeps Progress":      {order: ByPartition, window: 1000, progress: true},
		"ByKey keeps the default cap":   {order: ByKey, wantMaxCon: 64},
		"ByKey keeps its fields":        {order: ByKey, maxConc: 8, drain: time.Second, wantMaxCon: 8},
		"ByKey batch keeps its fields":  {order: ByKey, window: 0, maxConc: 8, wantMaxCon: 8},
	} {
		t.Run(name, func(t *testing.T) {
			c := validConfig()
			c.Ordering, c.PartitionWindow, c.MaxConcurrency, c.DrainTimeout = tc.order, tc.window, tc.maxConc, tc.drain
			if tc.progress {
				c.Progress = &Progress{}
			}
			got, err := c.withDefaults()
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("withDefaults: %v", err)
				}
				if got.MaxConcurrency != tc.wantMaxCon {
					t.Errorf("MaxConcurrency = %d, want %d", got.MaxConcurrency, tc.wantMaxCon)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("withDefaults = %v, want an error naming %s", err, tc.wantErr)
			}
		})
	}
}

// The path choice: ByPartition with PartitionWindow 0 keeps the batch path
// whatever the balancer, and ByKey streams as before.
func TestByPartitionStreamsOnlyWithWindow(t *testing.T) {
	brokers := testenv.Brokers(t)
	cfg := streamConfig(brokers, "t", testenv.Group(t))
	cfg.Ordering, cfg.PartitionWindow = ByPartition, 0
	w := selected(t, cfg)
	if w.path.on || !strings.Contains(w.path.why, "PartitionWindow") {
		t.Errorf("path = %+v, want the batch path: ByPartition streams only with Config.PartitionWindow set", w.path)
	}
	cfg.PartitionWindow = 1
	if w = selected(t, cfg); !w.path.on {
		t.Errorf("path = %+v (%s), want streaming with PartitionWindow 1", w.path, w.path.why)
	}
	cfg.Ordering = ByKey
	cfg.PartitionWindow = 0
	if w = selected(t, cfg); !w.path.on {
		t.Errorf("ByKey path = %+v (%s), want streaming unchanged", w.path, w.path.why)
	}
}
