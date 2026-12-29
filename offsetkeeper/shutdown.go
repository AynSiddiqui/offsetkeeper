package offsetkeeper

import (
	"errors"
	"maps"
	"slices"
	"time"
)

// runStream is a streaming Run between the creation of its client and its leave
// of the group.
func (w *worker) runStream() error {
	w.wg.Go(w.commitLoop)
	// A poll waits, whatever its ctx, while a rebalance callback runs, so the
	// shutdown deadlines are set here as soon as the ctx ends.
	w.wg.Go(func() {
		<-w.ctx.Done()
		w.beginClose()
	})
	w.pollStream()
	return w.shutdown()
}

// shutdown ends a streaming Run: nothing more starts, every era drains under one
// deadline, the settled prefixes are committed once and the Run's goroutines
// stop. It runs on Run's goroutine, after the last poll. It returns the first
// processing error joined with the oversized batches its partitions end at and the
// final commit errors.
func (w *worker) shutdown() error {
	start := time.Now()
	deadline := w.beginClose()
	w.cl.AllowRebalance() // a rebalance may now run beside the drain
	w.cancel()            // and with it the handlers' contexts
	// A revoke in progress ends by the same deadlines. One that comes later waits
	// until what is drained here is committed, so the group cannot hand those
	// partitions on before that.
	w.cbMu.Lock()
	w.mu.Lock()
	owned := map[string][]int32{}
	for tp := range w.parts {
		owned[tp.topic] = append(owned[tp.topic], tp.partition)
	}
	parts := w.takeLocked(owned)
	var unread []error
	for _, p := range parts {
		if p.unread != nil && p.unread != w.firstErr {
			unread = append(unread, p.unread)
		}
	}
	all := slices.Clone(parts)
	for _, set := range w.draining {
		all = slices.AppendSeq(all, maps.Keys(set))
	}
	w.mu.Unlock()
	w.drain(all, deadline)
	err := w.commitFinal(parts)
	w.letGo(w.cl, owned)
	w.mu.Lock()
	lost := w.lostParts // all of them: no era is left to lose
	w.mu.Unlock()
	w.cbMu.Unlock()
	w.reportDrain(DrainReasonShutdown, parts, start)
	w.reportDrain(DrainReasonLost, lost, start)
	w.callCancel() // before the wait: an unanswered commit must not hold it
	w.wg.Wait()
	w.mu.Lock()
	defer w.mu.Unlock()
	return errors.Join(slices.Concat(w.errsLocked(), unread, w.finalErrs, []error{err})...)
}

// stopStream cancels the contexts of startStream, on every way out of Run.
// It runs outside any lock: cancelling base reads the caller's ctx, whose
// Done and Value may be caller code.
func (w *worker) stopStream() {
	w.cancel()
	w.callCancel()
	w.baseCancel()
}
