package main

import (
	"context"
	"testing"
	"time"

	"github.com/AynSiddiqui/offsetkeeper/offsetkeeper"
)

func TestByKeyKeepsHotKeyOrderAndFreesOthers(t *testing.T) {
	const records = 3 * keys
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c, err := seed(ctx, records)
	if err != nil {
		t.Fatalf("seed: %v", err)
	}
	defer c.Close()
	serial, err := run(ctx, c.ListenAddrs(), "serial", offsetkeeper.ByPartition, records)
	if err != nil {
		t.Fatalf("ByPartition: %v", err)
	}
	keyed, err := run(ctx, c.ListenAddrs(), "keyed", offsetkeeper.ByKey, records)
	if err != nil {
		t.Fatalf("ByKey: %v", err)
	}
	for name, r := range map[string]result{"ByPartition": serial, "ByKey": keyed} {
		if len(r.hotOffsets) != 3 || !r.hotInOrder() {
			t.Errorf("%s hot-0 offsets = %v (overlap %t), want 3 in order, no overlap", name, r.hotOffsets, r.overlap)
		}
	}
	if keyed.early <= serial.early {
		t.Errorf("other-key records done early: ByKey %d, ByPartition %d, want ByKey more", keyed.early, serial.early)
	}
}
