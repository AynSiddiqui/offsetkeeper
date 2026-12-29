package oracle_test

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// frame is one Kafka request or response seen on a consumer's wire. req is
// decoded for OffsetCommit, Produce and OffsetFetch, resp only on their replies.
type frame struct {
	key   int16
	reply bool
	req   kmsg.Request
	resp  kmsg.Response
}

// wire sits between a consumer under test and its broker, through kgo.Dialer, so
// the same faults work on kfake, Kafka and Redpanda without a proxy. on is called
// with each request before it is sent and with each response after the broker
// sent it. It may block, to delay that frame. Returning true loses the frame and
// closes the connection: a lost request never reaches the broker, a lost reply
// was already produced by it. on is called concurrently. Plaintext only.
type wire struct {
	on   func(frame) (drop bool)
	fail func(error) // a frame could not be decoded
}

func (w *wire) opt() kgo.Opt {
	return kgo.Dialer(func(ctx context.Context, network, host string) (net.Conn, error) {
		var d net.Dialer
		c, err := d.DialContext(ctx, network, host)
		if err != nil {
			return nil, err
		}
		return &wireConn{Conn: c, w: w, pending: map[uint32]frame{}}, nil
	})
}

// wireConn reframes the Kafka protocol: requests are size, api key, version,
// correlation ID; responses are size, correlation ID.
type wireConn struct {
	net.Conn
	w       *wire
	out, in []byte // partial request; response bytes not yet handed to the client
	mu      sync.Mutex
	pending map[uint32]frame // correlation ID -> request awaiting a reply
}

func (c *wireConn) Write(p []byte) (int, error) {
	c.out = append(c.out, p...)
	for len(c.out) >= 4 {
		n := 4 + int(binary.BigEndian.Uint32(c.out))
		if len(c.out) < n {
			break
		}
		b := c.out[:n]
		f := frame{key: int16(binary.BigEndian.Uint16(b[4:]))}
		if f.key == int16(kmsg.OffsetCommit) || f.key == int16(kmsg.Produce) || f.key == int16(kmsg.OffsetFetch) {
			req, err := decodeRequest(b)
			if err != nil {
				c.w.fail(err)
			}
			f.req = req
		}
		if c.w.on(f) {
			_ = c.Close()    // closing is the fault; its error changes nothing
			return 0, io.EOF // what a dropped connection looks like, so kgo applies its usual retry rules
		}
		c.mu.Lock()
		c.pending[binary.BigEndian.Uint32(b[8:])] = f
		c.mu.Unlock()
		if _, err := c.Conn.Write(b); err != nil {
			return 0, err
		}
		c.out = c.out[n:]
	}
	return len(p), nil
}

func (c *wireConn) Read(p []byte) (int, error) {
	if len(c.in) == 0 {
		var size [4]byte
		if _, err := io.ReadFull(c.Conn, size[:]); err != nil {
			return 0, err
		}
		b := make([]byte, 4+binary.BigEndian.Uint32(size[:]))
		copy(b, size[:])
		if _, err := io.ReadFull(c.Conn, b[4:]); err != nil {
			return 0, err
		}
		corr := binary.BigEndian.Uint32(b[4:])
		c.mu.Lock()
		f, ok := c.pending[corr]
		delete(c.pending, corr)
		c.mu.Unlock()
		if ok {
			f.reply = true
			if f.req != nil {
				resp, err := decodeResponse(b, f.req)
				if err != nil {
					c.w.fail(err)
				}
				f.resp = resp
			}
			if c.w.on(f) {
				_ = c.Close()    // closing is the fault; its error changes nothing
				return 0, io.EOF // what a dropped connection looks like, so kgo applies its usual retry rules
			}
		}
		c.in = b
	}
	n := copy(p, c.in)
	c.in = c.in[n:]
	return n, nil
}

var errShort = errors.New("oracle: short Kafka frame")

// skipTags drops a flexible header's tagged fields.
func skipTags(b []byte) ([]byte, error) {
	next := func() (uint64, bool) {
		v, n := binary.Uvarint(b)
		if n <= 0 {
			return 0, false
		}
		b = b[n:]
		return v, true
	}
	count, ok := next()
	for range count {
		_, tagOK := next()
		size, sizeOK := next()
		if !tagOK || !sizeOK || size > uint64(len(b)) {
			return nil, errShort
		}
		b = b[size:]
	}
	if !ok {
		return nil, errShort
	}
	return b, nil
}

func decodeRequest(b []byte) (kmsg.Request, error) {
	if len(b) < 14 {
		return nil, errShort
	}
	req := kmsg.RequestForKey(int16(binary.BigEndian.Uint16(b[4:])))
	req.SetVersion(int16(binary.BigEndian.Uint16(b[6:])))
	body := b[14:] // size, key, version, correlation ID, client ID length
	if n := int(int16(binary.BigEndian.Uint16(b[12:]))); n > 0 {
		if n > len(body) {
			return nil, errShort
		}
		body = body[n:]
	}
	if req.IsFlexible() {
		var err error
		if body, err = skipTags(body); err != nil {
			return nil, err
		}
	}
	return req, req.ReadFrom(body)
}

func decodeResponse(b []byte, req kmsg.Request) (kmsg.Response, error) {
	resp := req.ResponseKind()
	body := b[8:] // size, correlation ID
	if resp.IsFlexible() {
		var err error
		if body, err = skipTags(body); err != nil {
			return nil, err
		}
	}
	return resp, resp.ReadFrom(body)
}

type sourceRecord struct {
	p int32
	o int64
}

// deadLetters names the source records a Produce request dead-letters, from
// their headers. The consumer under test must not compress.
func deadLetters(req *kmsg.ProduceRequest) (out []sourceRecord, err error) {
	for _, t := range req.Topics {
		for _, p := range t.Partitions {
			var batch kmsg.RecordBatch
			if err := batch.ReadFrom(p.Records); err != nil {
				return nil, err
			}
			if batch.Attributes&7 != 0 {
				return nil, errors.New("oracle: compressed produce batch")
			}
			rest := batch.Records
			for range batch.NumRecords {
				length, n := binary.Varint(rest)
				if n <= 0 || length < 0 || length > int64(len(rest)-n) {
					return nil, errShort
				}
				var rec kmsg.Record
				if err := rec.ReadFrom(rest[:n+int(length)]); err != nil {
					return nil, err
				}
				rest = rest[n+int(length):]
				src := sourceRecord{p: -1, o: -1}
				for _, h := range rec.Headers {
					v, perr := strconv.ParseInt(string(h.Value), 10, 64)
					switch {
					case h.Key == "offsetkeeper.source.partition" && perr == nil:
						src.p = int32(v)
					case h.Key == "offsetkeeper.source.offset" && perr == nil:
						src.o = v
					}
				}
				if src.p < 0 || src.o < 0 {
					return nil, fmt.Errorf("oracle: produced record without source headers: %v", rec.Headers)
				}
				out = append(out, src)
			}
		}
	}
	return out, nil
}

// succeeded lists the requested partitions the response accepted.
func succeeded(req *kmsg.OffsetCommitRequest, resp *kmsg.OffsetCommitResponse) (out []kmsg.OffsetCommitRequestTopicPartition) {
	refused := map[int32]bool{}
	for _, t := range resp.Topics { // the group's only topic
		for _, p := range t.Partitions {
			refused[p.Partition] = p.ErrorCode != 0
		}
	}
	for _, t := range req.Topics {
		for _, p := range t.Partitions {
			if no, answered := refused[p.Partition]; answered && !no {
				out = append(out, p)
			}
		}
	}
	return out
}

// produced reports whether every partition of the response was written.
func produced(resp *kmsg.ProduceResponse) bool {
	for _, t := range resp.Topics {
		for _, p := range t.Partitions {
			if p.ErrorCode != 0 {
				return false
			}
		}
	}
	return len(resp.Topics) > 0
}
