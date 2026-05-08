// SPDX-License-Identifier: AGPL-3.0-only

package warpstreamclient

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// DirectProducer produces to a specific Warpstream agent by its Kafka NodeID.
// Implementations must be safe for concurrent use.
type DirectProducer interface {
	Produce(ctx context.Context, nodeID int32, req *kmsg.ProduceRequest) (*kmsg.ProduceResponse, error)
}

// KafkaDirectProducerConfig holds the per-request timings for
// KafkaDirectProducer.
type KafkaDirectProducerConfig struct {
	// ProduceRequestTimeout is the agent-side deadline written into
	// ProduceRequest.TimeoutMillis. The agent replies with REQUEST_TIMED_OUT
	// after this much wall-clock without committing.
	ProduceRequestTimeout time.Duration

	// ProduceRequestTimeoutOverhead is added on top of ProduceRequestTimeout
	// to compute the client-side ctx deadline. Always strictly greater than zero
	// so the client never kills a connection while the agent is still legitimately
	// working.
	ProduceRequestTimeoutOverhead time.Duration
}

// Validate returns an error if the config is invalid.
func (c *KafkaDirectProducerConfig) Validate() error {
	if c.ProduceRequestTimeout <= 0 {
		return errors.New("produce request timeout must be positive")
	}
	if c.ProduceRequestTimeoutOverhead <= 0 {
		return errors.New("produce request timeout overhead must be positive")
	}
	return nil
}

// KafkaDirectProducer implements DirectProducer using kgo.Client.
// Per-request timing is enforced here, not at a higher layer.
//
// This is the only type in this package that depends on kgo.Client directly.
type KafkaDirectProducer struct {
	client  *kgo.Client
	cfg     KafkaDirectProducerConfig
	metrics *metrics
}

// NewKafkaDirectProducer returns a KafkaDirectProducer backed by client.
func NewKafkaDirectProducer(client *kgo.Client, cfg KafkaDirectProducerConfig, m *metrics) *KafkaDirectProducer {
	return &KafkaDirectProducer{client: client, cfg: cfg, metrics: m}
}

// Produce implements DirectProducer.
func (s *KafkaDirectProducer) Produce(ctx context.Context, nodeID int32, req *kmsg.ProduceRequest) (*kmsg.ProduceResponse, error) {
	req.SetTimeout(int32(s.cfg.ProduceRequestTimeout.Milliseconds()))

	attemptCtx, cancel := context.WithTimeout(ctx, s.cfg.ProduceRequestTimeout+s.cfg.ProduceRequestTimeoutOverhead)
	defer cancel()

	// Uses Broker.Request (not RetriableRequest) so franz-go's internal retry
	// loop stays out of the way: retries are owned by the caller.
	s.metrics.produceRequestsTotal.Inc()
	resp, err := s.client.Broker(int(nodeID)).Request(attemptCtx, req)
	if err != nil {
		s.metrics.produceRequestsFailedTotal.WithLabelValues(getProduceErrClass(err).reason).Inc()
		return nil, err
	}
	pr, ok := resp.(*kmsg.ProduceResponse)
	if !ok {
		s.metrics.produceRequestsFailedTotal.WithLabelValues("unknown").Inc()
		return nil, fmt.Errorf("unexpected response type %T", resp)
	}
	return pr, nil
}

// produceErrClass is the output of getProduceErrClass: a stable reason label
// for metrics plus a flag for whether the retry layer should try again.
type produceErrClass struct {
	reason    string
	retriable bool
}

// getProduceErrClass categorises err.
func getProduceErrClass(err error) produceErrClass {
	switch {
	case errors.Is(err, context.Canceled):
		return produceErrClass{reason: "canceled", retriable: false}
	case errors.Is(err, context.DeadlineExceeded):
		return produceErrClass{reason: "timeout", retriable: true}
	case kerr.IsRetriable(err):
		return produceErrClass{reason: "kafka_retriable_error", retriable: true}
	case kgo.IsRetryableBrokerErr(err):
		return produceErrClass{reason: "transport", retriable: true}
	}
	// Distinguish a known-but-non-retriable kerr error (MessageTooLarge,
	// auth, etc.) from anything else. Unknown errors stay non-retriable: we
	// don't know whether retrying is safe, and the conservative choice is to
	// surface the error rather than spin.
	if kerrErr := (*kerr.Error)(nil); errors.As(err, &kerrErr) {
		return produceErrClass{reason: "kafka_non_retriable_error", retriable: false}
	}
	return produceErrClass{reason: "unknown", retriable: false}
}
