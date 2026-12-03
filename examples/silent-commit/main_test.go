package main

import (
	"context"
	"io"
	"slices"
	"testing"
	"time"
)

func TestDemo(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	hand, keeper, err := demo(ctx, io.Discard)
	if err != nil {
		t.Fatalf("demo: %v", err)
	}
	if hand.committed != records || !slices.Equal(hand.lost, []int64{bad}) {
		t.Errorf("hand-rolled = %+v, want committed %d, lost [%d]", hand, records, bad)
	}
	if keeper.committed != bad || len(keeper.lost) != 0 {
		t.Errorf("offsetkeeper = %+v, want committed %d, lost none", keeper, bad)
	}
}
