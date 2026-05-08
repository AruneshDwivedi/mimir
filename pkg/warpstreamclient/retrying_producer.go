// SPDX-License-Identifier: AGPL-3.0-only

package warpstreamclient

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// backoffJitterFraction is the ±fraction applied around the exponential
// backoff base. Hardcoded because exposing it as a knob has no operational
// payoff: the value barely matters as long as it's in the 0.1–0.3 range that
// prevents thundering-herd alignment.
const backoffJitterFraction = 0.2

// RetryingProducerConfig holds the configurable timings for RetryingProducer.
type RetryingProducerConfig struct {
	// Backoff schedule between retry attempts. Jitter is applied at ±20% of
	// the computed exponential base; not configurable because the value
	// barely matters and exposing it just adds a knob with no operational
	// payoff.
	BackoffMin time.Duration
	BackoffMax time.Duration

	// RetryThresholdMultiplier defines "is there enough time for one more
	// attempt": skip the next retry if the remaining ctx time is less than
	// nextBackoff + RetryThresholdMultiplier * baselineLatency. Aggressive
	// defaults (<1) trade "give up early" for "try anyway, the actual
	// attempt may be faster than baseline". On cold start (no baseline yet)
	// the threshold is 0 so the check degrades to "do I have at least one
	// backoff sleep's worth of time".
	RetryThresholdMultiplier float64

	// MaxAttempts is the cap on the total number of Produce attempts. 0
	// disables retries entirely: only the first attempt is made and its
	// outcome surfaces directly. The primary cap on retries in normal
	// operation is the ctx deadline; MaxAttempts is the safety net.
	MaxAttempts int
}

// Validate returns an error if the retry config is invalid.
func (c *RetryingProducerConfig) Validate() error {
	if c.BackoffMin <= 0 {
		return errors.New("backoff min must be positive")
	}
	if c.BackoffMax < c.BackoffMin {
		return errors.New("backoff max must be >= backoff min")
	}
	if c.RetryThresholdMultiplier < 0 {
		return errors.New("retry threshold multiplier must be non-negative")
	}
	if c.MaxAttempts < 0 {
		return errors.New("max attempts must be non-negative")
	}
	return nil
}

// RetryingProducer wraps a DirectProducer with a per-attempt timeout and an
// exponential-backoff retry loop bounded by the outer ctx deadline. It exists
// because warpstream's stateless-agent contract is at-least-once with no
// in-partition sequencing — both stronger constraints than franz-go's
// idempotent producer assumes — which lets us classify more errors as
// retriable and skip franz-go's failAllRecords cascade.
//
// Layering note: retries here are *same-agent* retries. They cover transient
// transport hiccups and brief broker-side overload, where the next attempt
// against the same agent is plausibly fast enough to succeed. They are not
// the right tool for "agent is genuinely slow" — that case surfaces as a
// per-attempt timeout, RetryingProducer gives up, and the Hedger fans out
// to a different agent.
type RetryingProducer struct {
	inner   DirectProducer
	stats   AgentStatsReader
	cfg     RetryingProducerConfig
	metrics *metrics
}

// NewRetryingProducer wraps inner with the retry behaviour described on
// RetryingProducer. stats is read-only and only used for the retry threshold
// heuristic.
func NewRetryingProducer(inner DirectProducer, stats AgentStatsReader, cfg RetryingProducerConfig, m *metrics) *RetryingProducer {
	if cfg.MaxAttempts <= 0 {
		// 0 (or negative) disables retries: only the first attempt is made.
		// Normalising here keeps the loop body free of the special case.
		cfg.MaxAttempts = 1
	}
	return &RetryingProducer{
		inner:   inner,
		stats:   stats,
		cfg:     cfg,
		metrics: m,
	}
}

// Produce sends req to nodeID, retrying on retriable errors with jittered
// exponential backoff. The per-attempt timeout is enforced by the inner
// DirectProducer; the whole call is bounded by ctx.
//
// On exhaustion (outer deadline reached, MaxAttempts reached, or the
// remaining ctx time is too small to be worth another attempt), returns the
// last error wrapped with kgo.ErrRecordTimeout.
func (p *RetryingProducer) Produce(ctx context.Context, nodeID int32, req *kmsg.ProduceRequest) (*kmsg.ProduceResponse, error) {
	var (
		lastErr error
		attempt int
		started = time.Now()
	)
	for {
		attempt++

		resp, err := p.inner.Produce(ctx, nodeID, req)

		if err == nil {
			p.metrics.produceRequestsAttemptsBeforeSucceeded.Observe(float64(attempt))
			return resp, nil
		}

		// Stop if the context has been canceled or its deadline exceeded.
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, p.wrapTimeout(attempt, started, err)
		}

		// Stop if the error is non-retriable.
		class := getProduceErrClass(err)
		if !class.retriable {
			return nil, err
		}
		lastErr = err

		// Stop if the max number of attempts have been exhausted.
		if attempt >= p.cfg.MaxAttempts {
			return nil, p.wrapTimeout(attempt, started, lastErr)
		}

		nextBackoff := p.backoff(attempt)

		// Stop if we don't have enough time for one more attempt. If the
		// minimum time can't be computed, then we skip this check.
		if minRequired, hasMin := p.minRemainingTimeToRetry(time.Now(), nodeID, nextBackoff); hasMin {
			deadline, ok := ctx.Deadline()
			if ok && time.Until(deadline) < minRequired {
				return nil, p.wrapTimeout(attempt, started, lastErr)
			}
		}

		if !sleep(ctx, nextBackoff) {
			return nil, p.wrapTimeout(attempt, started, lastErr)
		}

		// Counted after the backoff sleep: if the sleep is canceled the retry
		// is never issued, so we don't count it.
		p.metrics.produceRequestsRetriedTotal.WithLabelValues(class.reason).Inc()
	}
}

// backoff returns the wall-clock backoff for the given attempt index (1-based).
func (p *RetryingProducer) backoff(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	// Exponential: BackoffMin × 2^(attempt-1).
	base := p.cfg.BackoffMin << (attempt - 1)
	if base <= 0 || base > p.cfg.BackoffMax {
		base = p.cfg.BackoffMax
	}

	// math/rand/v2 is goroutine-safe and lock-free (per-P generators), and
	// auto-seeded — no shared rng instance needed.
	jitter := 1 + backoffJitterFraction*(2*rand.Float64()-1)

	d := time.Duration(float64(base) * jitter)
	if d < p.cfg.BackoffMin {
		d = p.cfg.BackoffMin
	}
	if d > p.cfg.BackoffMax {
		d = p.cfg.BackoffMax
	}
	return d
}

// minRemainingTimeToRetry returns the minimum ctx-remaining time the retry
// loop needs to consider issuing one more attempt.
func (p *RetryingProducer) minRemainingTimeToRetry(now time.Time, nodeID int32, nextBackoff time.Duration) (time.Duration, bool) {
	scale := func(d time.Duration) time.Duration {
		return time.Duration(float64(d) * p.cfg.RetryThresholdMultiplier)
	}
	if agent, ok := p.stats.AgentStats(now, nodeID); ok && agent.Latency > 0 {
		return nextBackoff + scale(agent.Latency), true
	}
	if cluster, ok := p.stats.ClusterStats(now, 1, 1); ok && cluster.BaselineLatency > 0 {
		return nextBackoff + scale(cluster.BaselineLatency), true
	}
	return 0, false
}

// wrapTimeout wraps lastErr with kgo.ErrRecordTimeout.
func (p *RetryingProducer) wrapTimeout(attempt int, started time.Time, lastErr error) error {
	return fmt.Errorf("%w: %d attempts over %s, last error: %w",
		kgo.ErrRecordTimeout, attempt, time.Since(started), lastErr)
}
