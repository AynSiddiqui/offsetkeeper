package main

import (
	"context"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// offsetRead is one partition's result of an independent broker read.
type offsetRead struct {
	val int64
	err bool // the read failed for this partition
}

// listEnds reads the broker end offset of every partition of topics with a
// client independent of the consumer. The bool reports the call itself; a
// partition missing from a successful call, or carrying an error, reads as
// failed. The end offset is what the log holds: what is waiting is the end
// minus the group checkpoint.
func listEnds(ctx context.Context, cl *kgo.Client, topics []string) (map[partKey]offsetRead, bool) {
	resp, err := kadm.NewClient(cl).ListEndOffsets(ctx, topics...)
	if err != nil {
		return nil, false
	}
	out := make(map[partKey]offsetRead, len(resp))
	for t, ps := range resp {
		for p, o := range ps {
			if o.Err != nil {
				out[partKey{t, p}] = offsetRead{err: true}
				continue
			}
			out[partKey{t, p}] = offsetRead{val: o.Offset}
		}
	}
	return out, true
}

// listCheckpoints reads the group's committed offset of every partition of
// topics with the same independent client. A partition with no commit reads
// as val -1; a failed read as err. The result is the broker's durable state,
// not this consumer's view of it: it moves under any member that commits.
func listCheckpoints(ctx context.Context, cl *kgo.Client, group string, topics []string) (map[partKey]offsetRead, bool) {
	resp, err := kadm.NewClient(cl).FetchOffsets(ctx, group)
	if err != nil {
		return nil, false
	}
	out := make(map[partKey]offsetRead)
	for _, t := range topics {
		for p, o := range resp[t] {
			if o.Err != nil {
				out[partKey{t, p}] = offsetRead{err: true}
				continue
			}
			out[partKey{t, p}] = offsetRead{val: o.At}
		}
	}
	return out, true
}
