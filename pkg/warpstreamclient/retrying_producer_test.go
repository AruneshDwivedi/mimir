// SPDX-License-Identifier: AGPL-3.0-only

package warpstreamclient

import (
	"context"
	"io"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	dskit_metrics "github.com/grafana/dskit/metrics"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// histogramFromGatherer extracts the *dto.Histogram for the named metric (no
// labels) from gatherer using dskit's metric helpers.
func histogramFromGatherer(t *testing.T, g prometheus.Gatherer, name string) (uint64, float64) {
	t.Helper()
	mfm, err := dskit_metrics.NewMetricFamilyMapFromGatherer(g)
	require.NoError(t, err)
	h, err := dskit_metrics.FindHistogramWithNameAndLabels(mfm, name)
	require.NoError(t, err)
	return h.GetSampleCount(), h.GetSampleSum()
}

// scriptedRespFn returns a respFn that consumes the next entry of steps on each
// call. When exhausted, the last entry repeats. Used to script per-attempt
// outcomes in retry-loop tests.
type scriptedStep struct {
	resp *kmsg.ProduceResponse
	err  error
}

func scriptedRespFn(steps ...scriptedStep) func(int32, *kmsg.ProduceRequest) (*kmsg.ProduceResponse, error) {
	var idx atomic.Int32
	return func(int32, *kmsg.ProduceRequest) (*kmsg.ProduceResponse, error) {
		i := int(idx.Add(1)) - 1
		if i >= len(steps) {
			i = len(steps) - 1
		}
		return steps[i].resp, steps[i].err
	}
}

// staticStats returns a fixed BaselineLatency from ClusterStats. ok=false
// produces "no stats yet" cold-start behaviour.
type staticStats struct {
	baseline time.Duration
	ok       bool
}

func (s staticStats) AgentStats(time.Time, int32) (AgentStats, bool) { return AgentStats{}, false }
func (s staticStats) ClusterStats(time.Time, float64, float64) (ClusterStats, bool) {
	return ClusterStats{BaselineLatency: s.baseline}, s.ok
}

// perNodeStaticStats lets tests fix per-agent latency and a cluster baseline
// so the retryThreshold resolution order can be exercised.
type perNodeStaticStats struct {
	agent   map[int32]AgentStats
	cluster ClusterStats
}

func (s perNodeStaticStats) AgentStats(_ time.Time, nodeID int32) (AgentStats, bool) {
	a, ok := s.agent[nodeID]
	return a, ok
}
func (s perNodeStaticStats) ClusterStats(time.Time, float64, float64) (ClusterStats, bool) {
	return s.cluster, s.cluster.BaselineLatency > 0
}

func defaultRetryConfig() RetryingProducerConfig {
	return RetryingProducerConfig{
		BackoffMin:               10 * time.Millisecond,
		BackoffMax:               100 * time.Millisecond,
		RetryThresholdMultiplier: 0.5,
		MaxAttempts:              8,
	}
}

func newProduceReq() *kmsg.ProduceRequest {
	r := kmsg.NewProduceRequest()
	return &r
}

func TestRetryingProducer_SuccessOnFirstAttempt(t *testing.T) {
	inner := newMockDirectProducer()
	inner.respFn = scriptedRespFn(scriptedStep{resp: &kmsg.ProduceResponse{}})
	reg := prometheus.NewPedanticRegistry()
	m := newMetrics(reg)
	p := NewRetryingProducer(inner, staticStats{baseline: 10 * time.Millisecond, ok: true}, defaultRetryConfig(), m)

	resp, err := p.Produce(context.Background(), 1, newProduceReq())
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Len(t, inner.recordedCalls(), 1)

	// No retries → produce_requests_retried_total stays empty.
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(``), "produce_requests_retried_total"))

	// One sample observed in the histogram, sum=1 (succeeded on attempt 1).
	count, sum := histogramFromGatherer(t, reg, "produce_requests_attempts_before_succeeded")
	assert.Equal(t, uint64(1), count)
	assert.Equal(t, float64(1), sum)
}

func TestRetryingProducer_RetriableThenSuccess(t *testing.T) {
	inner := newMockDirectProducer()
	inner.respFn = scriptedRespFn(
		scriptedStep{err: kerr.LeaderNotAvailable},
		scriptedStep{err: kerr.RequestTimedOut},
		scriptedStep{resp: &kmsg.ProduceResponse{}},
	)
	reg := prometheus.NewPedanticRegistry()
	m := newMetrics(reg)
	cfg := defaultRetryConfig()
	cfg.BackoffMin = time.Millisecond
	cfg.BackoffMax = time.Millisecond
	p := NewRetryingProducer(inner, staticStats{baseline: time.Millisecond, ok: true}, cfg, m)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := p.Produce(ctx, 1, newProduceReq())
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Len(t, inner.recordedCalls(), 3)

	// Both retries had reason="kafka_retriable_error" (LeaderNotAvailable and RequestTimedOut).
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(`
		# HELP produce_requests_retried_total Total number of Produce request retries the retry layer issued, by reason (the failure that triggered the retry).
		# TYPE produce_requests_retried_total counter
		produce_requests_retried_total{reason="kafka_retriable_error"} 2
	`), "produce_requests_retried_total"))

	// One sample observed (the eventually-successful Produce), sum=3 (succeeded on attempt 3).
	count, sum := histogramFromGatherer(t, reg, "produce_requests_attempts_before_succeeded")
	assert.Equal(t, uint64(1), count)
	assert.Equal(t, float64(3), sum)
}

func TestRetryingProducer_NonRetriableErrorReturnsImmediately(t *testing.T) {
	inner := newMockDirectProducer()
	inner.respFn = scriptedRespFn(scriptedStep{err: kerr.MessageTooLarge})
	reg := prometheus.NewPedanticRegistry()
	m := newMetrics(reg)
	p := NewRetryingProducer(inner, staticStats{}, defaultRetryConfig(), m)

	_, err := p.Produce(context.Background(), 1, newProduceReq())
	require.ErrorIs(t, err, kerr.MessageTooLarge)
	assert.NotErrorIs(t, err, kgo.ErrRecordTimeout)
	assert.Len(t, inner.recordedCalls(), 1)

	// Non-retriable failure → no retry counted, no successful-attempts histogram sample.
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(``), "produce_requests_retried_total"))
	count, _ := histogramFromGatherer(t, reg, "produce_requests_attempts_before_succeeded")
	assert.Equal(t, uint64(0), count)
}

func TestRetryingProducer_TransportErrorIsRetried(t *testing.T) {
	// io.EOF is recognised as retriable by kgo.IsRetryableBrokerErr (it's
	// what franz-go sees when a broker kills a connection mid-response).
	inner := newMockDirectProducer()
	inner.respFn = scriptedRespFn(
		scriptedStep{err: io.EOF},
		scriptedStep{resp: &kmsg.ProduceResponse{}},
	)
	reg := prometheus.NewPedanticRegistry()
	m := newMetrics(reg)
	cfg := defaultRetryConfig()
	cfg.BackoffMin = time.Millisecond
	cfg.BackoffMax = time.Millisecond
	p := NewRetryingProducer(inner, staticStats{baseline: time.Millisecond, ok: true}, cfg, m)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := p.Produce(ctx, 1, newProduceReq())
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Len(t, inner.recordedCalls(), 2)

	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(`
		# HELP produce_requests_retried_total Total number of Produce request retries the retry layer issued, by reason (the failure that triggered the retry).
		# TYPE produce_requests_retried_total counter
		produce_requests_retried_total{reason="transport"} 1
	`), "produce_requests_retried_total"))
}

func TestRetryingProducer_DeadlineExceededFromInnerIsRetried(t *testing.T) {
	// Inner DirectProducer is responsible for enforcing the per-attempt
	// timeout; on expiry it returns context.DeadlineExceeded. RetryingProducer
	// must classify that as retriable (the outer ctx is still alive — only
	// the per-attempt one fired).
	inner := newMockDirectProducer()
	inner.respFn = scriptedRespFn(
		scriptedStep{err: context.DeadlineExceeded},
		scriptedStep{resp: &kmsg.ProduceResponse{}},
	)
	reg := prometheus.NewPedanticRegistry()
	m := newMetrics(reg)
	cfg := defaultRetryConfig()
	cfg.BackoffMin = time.Millisecond
	cfg.BackoffMax = time.Millisecond
	p := NewRetryingProducer(inner, staticStats{baseline: time.Millisecond, ok: true}, cfg, m)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := p.Produce(ctx, 1, newProduceReq())
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Len(t, inner.recordedCalls(), 2)

	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(`
		# HELP produce_requests_retried_total Total number of Produce request retries the retry layer issued, by reason (the failure that triggered the retry).
		# TYPE produce_requests_retried_total counter
		produce_requests_retried_total{reason="timeout"} 1
	`), "produce_requests_retried_total"))
}

func TestRetryingProducer_OuterCtxCancelledTerminates(t *testing.T) {
	inner := newMockDirectProducer()
	inner.errs[1] = kerr.LeaderNotAvailable
	m := newMetrics(prometheus.NewPedanticRegistry())
	cfg := defaultRetryConfig()
	cfg.BackoffMin = 100 * time.Millisecond
	cfg.BackoffMax = 100 * time.Millisecond
	p := NewRetryingProducer(inner, staticStats{baseline: time.Millisecond, ok: true}, cfg, m)

	ctx, cancel := context.WithCancel(context.Background())
	// Cancel after a short delay so the first attempt can fail and the
	// backoff sleep observes the cancel.
	time.AfterFunc(10*time.Millisecond, cancel)

	_, err := p.Produce(ctx, 1, newProduceReq())
	require.ErrorIs(t, err, kgo.ErrRecordTimeout)
}

func TestRetryingProducer_MaxAttemptsZeroDisablesRetries(t *testing.T) {
	// MaxAttempts=0 must mean "no retries" — the first attempt's outcome
	// surfaces directly (in this case, a retriable kerr error).
	inner := newMockDirectProducer()
	inner.errs[1] = kerr.LeaderNotAvailable
	reg := prometheus.NewPedanticRegistry()
	m := newMetrics(reg)
	cfg := defaultRetryConfig()
	cfg.MaxAttempts = 0
	cfg.BackoffMin = time.Millisecond
	cfg.BackoffMax = time.Millisecond
	p := NewRetryingProducer(inner, staticStats{baseline: time.Millisecond, ok: true}, cfg, m)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := p.Produce(ctx, 1, newProduceReq())
	require.ErrorIs(t, err, kgo.ErrRecordTimeout)
	assert.Len(t, inner.recordedCalls(), 1, "MaxAttempts=0 must produce exactly one attempt")

	// No retry was issued.
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(``), "produce_requests_retried_total"))
}

func TestRetryingProducer_MaxAttemptsRespected(t *testing.T) {
	inner := newMockDirectProducer()
	inner.errs[1] = kerr.LeaderNotAvailable
	reg := prometheus.NewPedanticRegistry()
	m := newMetrics(reg)
	cfg := defaultRetryConfig()
	cfg.MaxAttempts = 3
	cfg.BackoffMin = time.Millisecond
	cfg.BackoffMax = time.Millisecond
	p := NewRetryingProducer(inner, staticStats{baseline: time.Millisecond, ok: true}, cfg, m)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := p.Produce(ctx, 1, newProduceReq())
	require.ErrorIs(t, err, kgo.ErrRecordTimeout)
	assert.Len(t, inner.recordedCalls(), 3)

	// 3 attempts, 2 retries between them (3rd attempt hits MaxAttempts and
	// is the one that gave up — no retry counted from it).
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(`
		# HELP produce_requests_retried_total Total number of Produce request retries the retry layer issued, by reason (the failure that triggered the retry).
		# TYPE produce_requests_retried_total counter
		produce_requests_retried_total{reason="kafka_retriable_error"} 2
	`), "produce_requests_retried_total"))

	// No success → no histogram sample.
	count, _ := histogramFromGatherer(t, reg, "produce_requests_attempts_before_succeeded")
	assert.Equal(t, uint64(0), count)
}

func TestRetryingProducer_ThresholdSkipWhenRemainingTooSmall(t *testing.T) {
	// Baseline 200ms + multiplier 0.5 → threshold 100ms. Backoff 50ms.
	// With remaining < 150ms after the first failed attempt, we should skip
	// the backoff and give up.
	inner := newMockDirectProducer()
	inner.errs[1] = kerr.LeaderNotAvailable
	reg := prometheus.NewPedanticRegistry()
	m := newMetrics(reg)
	cfg := defaultRetryConfig()
	cfg.BackoffMin = 50 * time.Millisecond
	cfg.BackoffMax = 50 * time.Millisecond
	p := NewRetryingProducer(inner, staticStats{baseline: 200 * time.Millisecond, ok: true}, cfg, m)

	// 30ms outer budget: less than backoff (50ms) + threshold (100ms) = 150ms.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()

	_, err := p.Produce(ctx, 1, newProduceReq())
	require.ErrorIs(t, err, kgo.ErrRecordTimeout)
	// Should give up without sleeping through a backoff, so only one attempt
	// and no retry was actually issued.
	assert.Len(t, inner.recordedCalls(), 1)
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(``), "produce_requests_retried_total"))
}

func TestRetryingProducer_ColdStartSkipsThreshold(t *testing.T) {
	// No agent/cluster stats → threshold check skipped entirely. Retries
	// proceed bounded only by MaxAttempts and the outer ctx.
	inner := newMockDirectProducer()
	inner.respFn = scriptedRespFn(
		scriptedStep{err: kerr.LeaderNotAvailable},
		scriptedStep{err: kerr.LeaderNotAvailable},
		scriptedStep{resp: &kmsg.ProduceResponse{}},
	)
	m := newMetrics(prometheus.NewPedanticRegistry())
	cfg := defaultRetryConfig()
	cfg.BackoffMin = time.Millisecond
	cfg.BackoffMax = time.Millisecond
	p := NewRetryingProducer(inner, staticStats{ok: false}, cfg, m)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := p.Produce(ctx, 1, newProduceReq())
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Len(t, inner.recordedCalls(), 3)
}

func TestRetryingProducer_NoDeadlineSkipsThreshold(t *testing.T) {
	// No outer ctx deadline → threshold check skipped (it'd be skipped
	// regardless because there's no ctx remaining to compare against).
	// Retries bounded only by MaxAttempts.
	inner := newMockDirectProducer()
	inner.respFn = scriptedRespFn(
		scriptedStep{err: kerr.LeaderNotAvailable},
		scriptedStep{err: kerr.LeaderNotAvailable},
		scriptedStep{resp: &kmsg.ProduceResponse{}},
	)
	m := newMetrics(prometheus.NewPedanticRegistry())
	cfg := defaultRetryConfig()
	cfg.BackoffMin = time.Millisecond
	cfg.BackoffMax = time.Millisecond
	p := NewRetryingProducer(inner, staticStats{baseline: time.Millisecond, ok: true}, cfg, m)

	resp, err := p.Produce(context.Background(), 1, newProduceReq())
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Len(t, inner.recordedCalls(), 3)
}

func TestRetryingProducer_PreferAgentStatsOverClusterStats(t *testing.T) {
	// AgentStats(nodeID).Latency=20ms, multiplier=0.5 → threshold=10ms
	// (cluster baseline is 1s but should be ignored because per-agent
	// stats are present and more specific).
	stats := perNodeStaticStats{
		agent:   map[int32]AgentStats{42: {Latency: 20 * time.Millisecond, RequestCount: 10}},
		cluster: ClusterStats{BaselineLatency: time.Second},
	}
	inner := newMockDirectProducer()
	inner.respFn = scriptedRespFn(
		scriptedStep{err: kerr.LeaderNotAvailable},
		scriptedStep{resp: &kmsg.ProduceResponse{}},
	)
	m := newMetrics(prometheus.NewPedanticRegistry())
	cfg := defaultRetryConfig()
	cfg.BackoffMin = time.Millisecond
	cfg.BackoffMax = time.Millisecond
	cfg.RetryThresholdMultiplier = 0.5
	p := NewRetryingProducer(inner, stats, cfg, m)

	// 100ms budget. After first attempt remaining ≈ 100ms. With per-agent
	// threshold 10ms, retry. With cluster threshold 500ms (would fall back
	// if agent stats ignored), we'd give up. Verify retry happens.
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	resp, err := p.Produce(ctx, 42, newProduceReq())
	require.NoError(t, err)
	require.NotNil(t, resp)
	assert.Len(t, inner.recordedCalls(), 2)
}

func TestRetryingProducer_TimeoutErrorWrapsLastErr(t *testing.T) {
	inner := newMockDirectProducer()
	inner.errs[1] = kerr.LeaderNotAvailable
	m := newMetrics(prometheus.NewPedanticRegistry())
	cfg := defaultRetryConfig()
	cfg.MaxAttempts = 1
	p := NewRetryingProducer(inner, staticStats{baseline: time.Millisecond, ok: true}, cfg, m)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, err := p.Produce(ctx, 1, newProduceReq())

	// Both the kgo.ErrRecordTimeout sentinel ("we gave up") and the
	// underlying last attempt's error ("why") must be reachable via
	// errors.Is on the returned error.
	require.ErrorIs(t, err, kgo.ErrRecordTimeout)
	require.ErrorIs(t, err, kerr.LeaderNotAvailable)
	assert.Contains(t, err.Error(), "LEADER_NOT_AVAILABLE")
}
