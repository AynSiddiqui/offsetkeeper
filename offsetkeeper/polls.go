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
	gen         int32 // of the group, as of the last report
	first, last time.Time
}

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

// pollStop returns the error that stops Run for what one poll reported, nil for
// none. now is when the poll returned and gen the group's generation then, below
// 1 while this client has not joined. It stops Run on a batch over
// kgo.MaxDecompressBatchBytes, which kgo reports once and never reads past, and on
// a permanent cause reported again and again for pollGrace. Only repeats count: a
// success without records is invisible here, so a report proves its error only up
// to the poll before it, kgo having held it since, and a gap of more than
// pollGrace between two reports starts over. So do another error of the same
// scope and a record received in it. Only Run's goroutine calls it.
func (w *worker) pollStop(now time.Time, gen int32, fetches kgo.Fetches) error {
	before := w.polledAt
	w.polledAt = now
	w.joined = w.joined || gen > 0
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
	for _, fe := range fetches.Errors() {
		if big, ok := errors.AsType[*kgo.ErrDecompressTooLarge](fe.Err); ok {
			errs = append(errs, fmt.Errorf("offsetkeeper: %s/%d offset %d: nothing past this batch can be read; restart Run with a larger kgo.MaxDecompressBatchBytes: %w", big.Topic, big.Partition, big.Offset, fe.Err))
			continue
		}
		scope := pollScope(fe)
		cause := pollCause(fe.Err, w.joined)
		if cause == "" {
			delete(w.faults, scope)
			continue
		}
		f, ok := w.faults[scope]
		// A partition's error from another generation is old: it may have been
		// another member's meanwhile, and working.
		if !ok || f.cause != cause || scope.partition >= 0 && f.gen != gen {
			f = pollFault{cause: cause, first: now}
		}
		f.gen, f.last = gen, now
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

// pollErr is pollStop for the poll that just returned.
func (w *worker) pollErr(fetches kgo.Fetches) error {
	_, gen := w.cl.GroupMetadata()
	return w.pollStop(time.Now(), gen, fetches)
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
