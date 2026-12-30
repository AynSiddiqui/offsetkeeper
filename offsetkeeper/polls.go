package offsetkeeper

import (
	"crypto/tls"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

// pollGrace is how long polls must keep reporting one permanent cause before it
// stops Run. It is longer than a session (45s by default): a crashed member's
// kgo.InstanceID can stay taken until its session ends. A var only so tests can
// shorten it.
var pollGrace = time.Minute

// permanentCodes are the broker errors only a change of configuration, rights or
// group membership ends. Every other error is left to kgo's retries, an unknown
// topic included, which may yet be created.
var permanentCodes = []*kerr.Error{
	kerr.TopicAuthorizationFailed,
	kerr.GroupAuthorizationFailed,
	kerr.SaslAuthenticationFailed,
	kerr.UnsupportedSaslMechanism,
	kerr.IllegalSaslState,
	kerr.FencedInstanceID, // another member runs under our kgo.InstanceID: this one is not coming back
	kerr.UnreleasedInstanceID,
	kerr.InconsistentGroupProtocol,
	kerr.InvalidGroupID,
	kerr.InvalidSessionTimeout,
	kerr.GroupMaxSizeReached,
	kerr.UnsupportedAssignor,
	kerr.UnsupportedVersion,
	kerr.InvalidRequest,
	kerr.InvalidRegularExpression,
	kerr.InvalidTopicException,
	kerr.OffsetOutOfRange, // surfaces only with a kgo.NoResetOffset reset
	kerr.UnsupportedCompressionType,
	kerr.UnsupportedForMessageFormat,
}

// pollFault is one permanent cause that polls keep reporting for one scope.
type pollFault struct {
	cause       string
	gen         int32        // worker.generation at first
	worked      groupSession // worker.worked at first
	first, last time.Time
}

// groupSession is the nth session of this client in its group that works, and the
// generation it was in.
type groupSession struct{ n, gen int32 }

// pollCause names the permanent cause of a poll's error, "" for any other error.
// Until this client joined its group, a refused certificate or a connection the
// broker closes unanswered is one too: a wrong TLS or SASL setup looks like that,
// and later so does an outage behind a load balancer.
func pollCause(err error, joined bool) string {
	for _, code := range permanentCodes {
		if errors.Is(err, code) {
			return code.Message
		}
	}
	if joined {
		return ""
	}
	_, eof := errors.AsType[*kgo.ErrFirstReadEOF](err)
	_, cert := errors.AsType[*tls.CertificateVerificationError](err)
	if eof || cert {
		return "TLS or SASL"
	}
	return ""
}

// pollStop returns the error that stops Run for a permanent cause that polls have
// reported again and again for pollGrace, nil for none. now is when this poll
// returned and gen the group's last generation this client joined, 0 before the
// first. Only repeats count: a success without records is invisible here, so a
// report proves its error only up to the poll before it, kgo having held it since,
// and a gap of more than pollGrace between two reports starts over. So do another
// error of the same scope and a record received in it. Only Run's goroutine calls
// it.
func (w *worker) pollStop(now time.Time, gen int32, fetches kgo.Fetches) error {
	before := w.polledAt
	w.polledAt = now
	for scope, f := range w.faults { // bounds what a regex that keeps matching new topics leaves
		if now.Sub(f.last) > pollGrace {
			delete(w.faults, scope)
		}
	}
	fetches.EachPartition(func(p kgo.FetchTopicPartition) {
		if len(p.Records) > 0 {
			delete(w.faults, topicPart{"", -1})
			delete(w.faults, topicPart{p.Topic, -1})
			delete(w.faults, topicPart{p.Topic, p.Partition})
		}
	})
	var errs []error
	w.mu.Lock()
	worked := w.worked
	w.mu.Unlock()
	for _, fe := range fetches.Errors() {
		scope := pollScope(fe)
		cause := pollCause(fe.Err, gen > 0)
		if cause == "" {
			delete(w.faults, scope)
			continue
		}
		f, ok := w.faults[scope]
		healed := false // a join says nothing about a topic
		switch {
		case scope.partition >= 0:
			// It may have been another member's meanwhile, and working.
			healed = f.gen != gen
		case scope.topic == "":
			// What refuses the client or its group was over only if one join both got
			// its offsets, which can be refused after every join, and was into another
			// generation: two members of one kgo.InstanceID take turns in the same.
			// A KIP-848 epoch also moves inside a session, which worked does not show:
			// there both must have happened, in any order.
			healed = f.worked != worked && (f.gen != worked.gen || w.epochs && f.gen != gen)
		}
		if !ok || f.cause != cause || healed {
			f = pollFault{cause: cause, gen: gen, worked: worked, first: now}
		}
		f.last = now
		if before.Sub(f.first) >= pollGrace {
			errs = append(errs, fmt.Errorf("offsetkeeper: %s: a permanent error for %s: %w", w.scopeName(scope), now.Sub(f.first).Round(time.Second), fe.Err))
			f.first = now // named once, though a poll may repeat it
		}
		if w.faults == nil {
			w.faults = map[topicPart]pollFault{}
		}
		w.faults[scope] = f
	}
	return errors.Join(errs...)
}

// pollScope is what a poll's error is about. Partition -1 stands for a whole
// topic, and with no topic for the client or its group: kgo reports those under
// partition 0 or -1.
func pollScope(fe kgo.FetchError) topicPart {
	if fe.Topic == "" {
		return topicPart{"", -1}
	}
	return topicPart{fe.Topic, fe.Partition}
}

func (w *worker) scopeName(s topicPart) string {
	switch {
	case s.topic == "":
		return "client or group " + w.cfg.Group
	case s.partition < 0:
		return "topic " + s.topic
	default:
		return fmt.Sprintf("%s/%d", s.topic, s.partition)
	}
}

// unreadable returns an error for each partition that a poll says ends at a batch
// over kgo.MaxDecompressBatchBytes: kgo reports it once and never reads past it.
func unreadable(fetches kgo.Fetches) map[topicPart]error {
	errs := map[topicPart]error{}
	for _, fe := range fetches.Errors() {
		if big, ok := errors.AsType[*kgo.ErrDecompressTooLarge](fe.Err); ok {
			errs[topicPart{big.Topic, big.Partition}] = fmt.Errorf("offsetkeeper: %s/%d offset %d: nothing past this batch can be read; restart Run with a larger kgo.MaxDecompressBatchBytes: %w", big.Topic, big.Partition, big.Offset, fe.Err)
		}
	}
	return errs
}

// failUnread stops Run for p.unread after pollGrace, unless p ends first: the next
// owner meets the batch itself. Without the wait a group that is restarted on it
// again and again would cancel its handlers each time and settle nothing.
func (w *worker) failUnread(p *part) {
	t := time.NewTimer(pollGrace)
	defer t.Stop()
	select {
	case <-p.ended:
	case <-t.C:
		w.mu.Lock()
		defer w.mu.Unlock()
		if !p.dead {
			w.failLocked(p.unread)
		}
	}
}

// pollErr is pollStop for the poll that just returned.
func (w *worker) pollErr(fetches kgo.Fetches) error {
	w.sawGeneration()
	return w.pollStop(time.Now(), w.generation.Load(), fetches)
}

// sawGeneration keeps the generation the client's member is in, if any.
func (w *worker) sawGeneration() {
	if _, gen := w.cl.GroupMetadata(); gen > 0 {
		w.generation.Store(gen)
	}
}

// firePollErrors runs OnPollError for what logFetchErrors logged since the last
// call. The poll loops call it outside mu.
func (w *worker) firePollErrors() {
	events := w.pollErrors
	w.pollErrors = nil
	for _, e := range events {
		runHookWaited(w, "OnPollError", w.cfg.Hooks.OnPollError, e)
	}
}
