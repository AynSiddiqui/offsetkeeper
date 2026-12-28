package offsetkeeper

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"
)

// maxBackoff caps the doubling so a large MaxAttempts cannot park a partition
// for minutes between attempts.
const maxBackoff = 30 * time.Second

type permanentError struct{ err error }

func (e *permanentError) Error() string { return e.err.Error() }
func (e *permanentError) Unwrap() error { return e.err }

// Permanent marks err as not retryable. errors.Is/As still see the wrapped error.
// Permanent(nil) returns nil.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return &permanentError{err}
}

type unavailableError struct{ err error }

func (e *unavailableError) Error() string { return e.err.Error() }
func (e *unavailableError) Unwrap() error { return e.err }

// Unavailable marks err as an outage of something the handler needs, not a fault
// of the record: the record is not bad, so it is never dead-lettered for it.
// errors.Is/As still see the wrapped error. Unavailable(nil) returns nil. It
// wins over [Permanent] when an error carries both, a dead letter being harder
// to undo than a hold. Where the consumer streams, an Unavailable error holds:
// the record is repeated with doubling backoff (cap 30s), each held wait a
// random duration in [d/2, d] so held keys do not probe a down service in
// lockstep, until it works, returns
// an ordinary error, the run is cancelled, or its partition's era ends, and the
// held tries do not count in MaxAttempts; their backoff count is for the current
// in-memory hold. A resumed held try takes one of max(1, MaxConcurrency/4)
// probe tokens before its handler slot, so held keys leave about three
// quarters of the slots to healthy ones from four slots up (two thirds at
// three, half at two, none at one) — though a recovered key can wait behind
// the slow probes of others — and its "handler reports an outage" line goes at
// most once per 10s per partition ownership, naming how many tries it
// suppressed. An ordinary error uses the remaining MaxAttempts budget and can
// dead-letter the record, so three unwrapped timeouts spread over hours of outage
// can dead-letter a good record even with holds between them. The hold lives in
// memory: a hold longer than the topic's retention
// can lose the unread records, and a clean stop can leave no checkpoint — under
// an AtEnd policy Run has confirmed a checkpoint at or before a held record
// before its handler runs, so a restart redelivers it, unless a
// kgo.AdjustFetchOffsetsFn is set (Run then sends no pin) or retention passed
// the checkpoint (Not promised). On the
// batch paths it counts as an ordinary failed attempt, and once they run out Run
// stops with it: the batch path does not hold.
func Unavailable(err error) error {
	if err == nil {
		return nil
	}
	return &unavailableError{err}
}

func isUnavailable(err error) bool {
	var u *unavailableError
	return errors.As(err, &u)
}

// backoffDelay is the wait after the failed-th failed attempt (failed >= 1):
// base, then doubled each time, capped at maxBackoff.
func backoffDelay(base time.Duration, failed int) time.Duration {
	d := base
	// d < maxBackoff before each doubling, so d*2 cannot overflow.
	for i := 1; i < failed && d < maxBackoff; i++ {
		d *= 2
	}
	return min(d, maxBackoff)
}

// retry calls fn up to maxAttempts times and returns how many calls it made and
// the last error (nil if an attempt succeeded). It stops early on a Permanent
// error and when ctx is done: a cancelled run must neither wait out a backoff
// nor start another attempt, so the wait selects on ctx instead of sleeping.
func retry(ctx context.Context, maxAttempts int, base time.Duration, fn func(context.Context) error) (int, error) {
	return retryNotify(ctx, maxAttempts, base, nil, fn, nil)
}

// retryNotify is retry plus onFail, called with the failed attempt, its error and
// the backoff just before each wait: only when another attempt is scheduled, so
// not once the cancel is seen.
//
// With a non-nil ended (streaming), an Unavailable error holds: the try is not
// counted and is repeated on its own backoff counter until ctx ends, ended is
// closed, or the error stops being an outage. Once ended is closed no further
// try starts and the error is errEraEnded itself, unwrapped; a counted retry
// ignores ended, so it outlives its era's end until the cancel.
func retryNotify(ctx context.Context, maxAttempts int, base time.Duration, ended <-chan struct{}, fn func(context.Context) error, onFail func(attempt int, err error, backoff time.Duration)) (int, error) {
	attempt, held := 1, 0
	for {
		err := fn(ctx)
		if err == nil {
			return attempt, nil
		}
		// A held try whose era ended is over, whatever the handler returned:
		// it is not counted, retried or dead-lettered.
		if held > 0 && ended != nil && isClosed(ended) {
			return attempt, errEraEnded
		}
		outage := isUnavailable(err)
		hold := ended != nil && outage
		// Unavailable wins over Permanent: an outage is no verdict on the record.
		// A hold repeats past MaxAttempts; on the batch paths an outage counts.
		var perm *permanentError
		if ctx.Err() != nil || !hold && (attempt >= maxAttempts || (!outage && errors.As(err, &perm))) {
			return attempt, err
		}
		d := backoffDelay(base, attempt)
		var cut <-chan struct{} // nil never ends: a counted retry outlives its era's end
		if hold {
			if isClosed(ended) {
				return attempt, errEraEnded
			}
			held++
			d, cut = backoffDelay(base, held), ended
			// A held wait spreads the probes of many held keys out: a random
			// duration in [d/2, d], so they do not retry in lockstep against a
			// down service. The announced Backoff is this backoff wait, with the
			// probe-token and slot waits coming on top; a counted retry keeps the
			// exact backoffDelay.
			if half := d / 2; half > 0 {
				d = half + time.Duration(rand.Int64N(int64(half)+1))
			}
		}
		if onFail != nil {
			onFail(attempt, err, d)
		}
		timer := time.NewTimer(d)
		select {
		case <-ctx.Done():
			timer.Stop()
			return attempt, err
		case <-cut:
			timer.Stop()
			return attempt, errEraEnded
		case <-timer.C:
		}
		// select picks at random when both are ready: a cancelled run, or an era
		// that ended as the wait ended, must not start another attempt. The ended
		// check is the only one a hold without a slot has.
		if ctx.Err() != nil {
			return attempt, err
		}
		if hold && isClosed(ended) {
			return attempt, errEraEnded
		}
		if !hold {
			attempt, held = attempt+1, 0
		}
	}
}
