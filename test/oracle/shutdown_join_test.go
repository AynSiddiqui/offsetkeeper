package oracle_test

import (
	"context"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/AynSiddiqui/offsetkeeper/offsetkeeper"
)

// pipeNet is a listener whose connections are net.Pipe, so kfake and kgo can run
// inside a synctest bubble: no real socket, hence a fake clock.
type pipeNet struct {
	conns  chan net.Conn
	closed chan struct{}
	once   sync.Once
}

func newPipeNet() *pipeNet {
	return &pipeNet{conns: make(chan net.Conn), closed: make(chan struct{})}
}

func (p *pipeNet) Accept() (net.Conn, error) {
	select {
	case c := <-p.conns:
		return c, nil
	case <-p.closed:
		return nil, net.ErrClosed
	}
}

func (p *pipeNet) Close() error   { p.once.Do(func() { close(p.closed) }); return nil }
func (p *pipeNet) Addr() net.Addr { return &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 9092} }

func (p *pipeNet) dial(ctx context.Context, _, _ string) (net.Conn, error) {
	client, server := net.Pipe()
	select {
	case p.conns <- server:
		return client, nil
	case <-p.closed:
		return nil, net.ErrClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Pins what Run's doc comment says about a cancel while a group join is in
// flight: with an unanswered join Run returns about 70s later (10s request
// overhead + 60s rebalance timeout, kgo defaults). If kgo changes that, this
// fails and the documented bound needs rewriting.
func TestShutdownWithJoinInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pn := newPipeNet()
		c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "joined"),
			kfake.ListenFn(func(string, string) (net.Listener, error) { return pn, nil }))
		if err != nil {
			t.Fatal(err)
		}
		defer c.Close()
		joining := make(chan struct{})
		var once sync.Once
		c.ControlKey(int16(kmsg.JoinGroup), func(kmsg.Request) (kmsg.Response, error, bool) {
			c.KeepControl()
			once.Do(func() { close(joining) })
			return nil, nil, true // no reply, ever
		})

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() {
			done <- offsetkeeper.Run(ctx, offsetkeeper.Config{
				Brokers: c.ListenAddrs(), Group: "g", Topics: []string{"joined"},
				Handler:    func(context.Context, *kgo.Record) error { return nil },
				Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
				ClientOpts: []kgo.Opt{kgo.Dialer(pn.dial)},
			})
		}()
		<-joining
		start := time.Now()
		cancel()
		err = <-done
		took := time.Since(start)
		t.Logf("Run returned %v after %s", err, took)
		if err != nil || took < 65*time.Second || took > 80*time.Second {
			t.Errorf("Run = %v after %s, want nil after about 70s", err, took)
		}
	})
}
