package tpcc

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"
)

type RunConfig struct {
	Scale                      Scale
	Seed                       uint64
	Clients, RunID, MaxRetries int
	Operations                 int // Per client. Zero uses Duration.
	Duration, Warmup           time.Duration
}

type Metrics struct {
	Requests         int64   `json:"requests"`
	Attempts         int64   `json:"attempts"`
	Commits          int64   `json:"commits"`
	ExpectedAborts   int64   `json:"expected_aborts"`
	Conflicts        int64   `json:"conflicts"`
	Retries          int64   `json:"retries"`
	UnexpectedErrors int64   `json:"unexpected_errors"`
	DeliveredOrders  int64   `json:"delivered_orders"`
	P50MS            float64 `json:"p50_ms"`
	P95MS            float64 `json:"p95_ms"`
	P99MS            float64 `json:"p99_ms"`
}

type RunReport struct {
	ElapsedSeconds              float64            `json:"elapsed_seconds"`
	Clients                     int                `json:"clients"`
	WarmupSeconds               float64            `json:"warmup_seconds"`
	WarmupElapsedSeconds        float64            `json:"warmup_elapsed_seconds"`
	WarmupTotals                Metrics            `json:"warmup_totals"`
	Metrics                     map[string]Metrics `json:"metrics"`
	Totals                      Metrics            `json:"totals"`
	CommittedNewOrdersPerMinute float64            `json:"committed_new_orders_per_minute"`
}

type sample struct {
	Metrics
	latency []time.Duration
}

const maxSequence = 1<<31 - 1

func (cfg RunConfig) check() error {
	if err := cfg.Scale.check(); err != nil {
		return err
	}
	if cfg.Clients < 1 || cfg.Clients > 65536 || cfg.RunID < 1 || cfg.RunID >= 16384 {
		return errors.New("clients must be 1–65536 and run-id must be 1–16383")
	}
	if cfg.MaxRetries < 0 || cfg.Operations < 0 || cfg.Operations > maxSequence || cfg.Warmup < 0 || cfg.Duration < 0 ||
		(cfg.Operations == 0 && cfg.Duration == 0) {
		return errors.New("invalid retry limit, operation count or time interval")
	}
	return nil
}

// Run times whole requests including retries. At the end of a timed phase no
// new requests are admitted. Already started requests finish and count in its
// numerator and elapsed time. The warmup phase uses separate metrics and keys.
func Run(ctx context.Context, store Store, cfg RunConfig) (RunReport, error) {
	if err := cfg.check(); err != nil {
		return RunReport{}, err
	}
	report := RunReport{Clients: cfg.Clients, WarmupSeconds: cfg.Warmup.Seconds()}
	if cfg.Warmup > 0 {
		samples, elapsed, err := runPhase(ctx, store, cfg, cfg.Warmup, 0, true)
		report.WarmupElapsedSeconds = elapsed.Seconds()
		_, report.WarmupTotals = summarize(samples)
		if err != nil {
			return report, fmt.Errorf("warmup: %w", err)
		}
	}
	samples, elapsed, err := runPhase(ctx, store, cfg, cfg.Duration, cfg.Operations, false)
	report.ElapsedSeconds = elapsed.Seconds()
	report.Metrics, report.Totals = summarize(samples)
	if elapsed > 0 {
		report.CommittedNewOrdersPerMinute = float64(report.Metrics[KindNames[NewOrderTxn]].Commits) / elapsed.Minutes()
	}
	return report, err
}

func runPhase(ctx context.Context, store Store, cfg RunConfig, duration time.Duration, operations int, warmup bool) ([][Kinds]sample, time.Duration, error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	stats := make([][Kinds]sample, cfg.Clients)
	started := make(chan struct{})
	var start time.Time
	var workers sync.WaitGroup
	workers.Add(cfg.Clients)
	for worker := range cfg.Clients {
		generator := NewGenerator(cfg.Scale, cfg.Seed, cfg.RunID, worker, warmup)
		go func() {
			defer workers.Done()
			<-started
			deadline := start.Add(duration)
			for n := 0; (operations > 0 && n < operations) || (operations == 0 && time.Now().Before(deadline)); n++ {
				if ctx.Err() != nil {
					return
				}
				if n >= maxSequence {
					cancel(fmt.Errorf("client %d exhausted its request sequence", worker))
					return
				}
				request := generator.Next()
				m := &stats[worker][request.Kind]
				begin := time.Now()
				m.Requests++
				err := retryRequest(ctx, store, request, cfg.MaxRetries, m)
				m.latency = append(m.latency, time.Since(begin))
				if err != nil {
					m.UnexpectedErrors++
					cancel(fmt.Errorf("client %d request %d (%s): %w", worker, n+1, KindNames[request.Kind], err))
					return
				}
			}
		}()
	}
	start = time.Now()
	close(started)
	workers.Wait()
	return stats, time.Since(start), context.Cause(ctx)
}

func retryRequest(ctx context.Context, store Store, request Request, limit int, m *sample) error {
	for retries := 0; ; retries++ {
		m.Attempts++
		outcome, err := ExecuteResult(ctx, store, request)
		switch {
		case err == nil:
			m.Commits++
			m.DeliveredOrders += outcome.DeliveredOrders
			return nil
		case errors.Is(err, ErrInvalidItem):
			m.ExpectedAborts++
			return nil
		case store.Retryable(err):
			m.Conflicts++
			if retries == limit {
				return fmt.Errorf("retry limit exhausted after %d retries: %w", limit, err)
			}
			// Jitter derives from the stable request ID so a retry never advances
			// the client's input stream. Bound backoff during prolonged contention.
			delay := time.Duration(1<<min(retries, 7))*50*time.Microsecond + time.Duration((request.HistoryKey>>32)%117)*time.Microsecond
			select {
			case <-time.After(delay):
				m.Retries++
			case <-ctx.Done():
				return ctx.Err()
			}
		default:
			return err
		}
	}
}

func (s *sample) add(other sample) {
	s.Requests += other.Requests
	s.Attempts += other.Attempts
	s.Commits += other.Commits
	s.ExpectedAborts += other.ExpectedAborts
	s.Conflicts += other.Conflicts
	s.Retries += other.Retries
	s.UnexpectedErrors += other.UnexpectedErrors
	s.DeliveredOrders += other.DeliveredOrders
	s.latency = append(s.latency, other.latency...)
}

func (s sample) summarize() Metrics {
	if len(s.latency) != 0 {
		slices.Sort(s.latency)
		percentile := func(p int) float64 {
			return float64(s.latency[(len(s.latency)*p+99)/100-1]) / float64(time.Millisecond)
		}
		s.P50MS, s.P95MS, s.P99MS = percentile(50), percentile(95), percentile(99)
	}
	return s.Metrics
}

func summarize(workers [][Kinds]sample) (map[string]Metrics, Metrics) {
	metrics := make(map[string]Metrics, Kinds)
	var total sample
	for kind, name := range KindNames {
		var aggregate sample
		for _, worker := range workers {
			aggregate.add(worker[kind])
		}
		metrics[name] = aggregate.summarize()
		total.add(aggregate)
	}
	return metrics, total.summarize()
}
