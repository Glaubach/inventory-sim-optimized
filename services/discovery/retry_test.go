package discovery

import (
	"context"
	"errors"
	"testing"
	"time"

	"inventory/infra/cloud"
	"inventory/infra/rt"
)

func TestRetryBackoffDeterministicAndBounded(t *testing.T) {
	base := 250 * time.Millisecond
	maxWait := 4 * time.Second

	for attempt := 0; attempt < 10; attempt++ {
		w1 := retryBackoff("acct-big:us-east-1", attempt, base, maxWait)
		w2 := retryBackoff("acct-big:us-east-1", attempt, base, maxWait)
		if w1 != w2 {
			t.Fatalf("attempt %d: non-deterministic backoff %v vs %v", attempt, w1, w2)
		}
		exp := base << min(attempt, 10)
		if exp > maxWait {
			exp = maxWait
		}
		if w1 < exp/2 || w1 > exp {
			t.Fatalf("attempt %d: backoff %v outside [%v, %v]", attempt, w1, exp/2, exp)
		}
	}

	// Different keys should generally produce different jitter values.
	a := retryBackoff("acct-big:us-east-1", 2, base, maxWait)
	b := retryBackoff("acct-big:eu-west-1", 2, base, maxWait)
	if a == b {
		t.Fatalf("expected distinct jitter for different keys, both got %v", a)
	}
}

func TestRetryWithSleepSucceedsAfterTransientErrors(t *testing.T) {
	ctx := context.Background()
	calls := 0
	var sleeps []time.Duration
	sleep := func(_ context.Context, d time.Duration) error {
		sleeps = append(sleeps, d)
		return nil
	}

	err := retryWithSleep(ctx, "k", 5, 100*time.Millisecond, time.Second, sleep, isCloudRetryable, func() error {
		calls++
		if calls < 3 {
			return cloud.ErrThrottled
		}
		return nil
	})
	if err != nil {
		t.Fatalf("expected success, got %v", err)
	}
	if calls != 3 {
		t.Fatalf("expected 3 calls, got %d", calls)
	}
	if len(sleeps) != 2 {
		t.Fatalf("expected 2 sleeps, got %d", len(sleeps))
	}
}

func TestRetryWithSleepStopsImmediatelyOnNonRetryableOrTimeout(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name string
		err  error
	}{
		{"unauthorized", cloud.ErrUnauthorized},
		{"invalid", cloud.ErrInvalid},
		{"job_timeout", rt.ErrJobTimeout},
		{"shutdown", rt.ErrShutdown},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			sleeps := 0
			sleep := func(_ context.Context, _ time.Duration) error {
				sleeps++
				return nil
			}
			err := retryWithSleep(ctx, tc.name, 5, 100*time.Millisecond, time.Second, sleep, isCloudRetryable, func() error {
				calls++
				return tc.err
			})
			if !errors.Is(err, tc.err) {
				t.Fatalf("expected %v, got %v", tc.err, err)
			}
			if calls != 1 || sleeps != 0 {
				t.Fatalf("expected 1 call and 0 sleeps, got calls=%d sleeps=%d", calls, sleeps)
			}
		})
	}
}

func TestRetryWithSleepExhaustsAttempts(t *testing.T) {
	ctx := context.Background()
	calls := 0
	sleeps := 0
	sleep := func(_ context.Context, _ time.Duration) error {
		sleeps++
		return nil
	}
	err := retryWithSleep(ctx, "exhaust", 4, 100*time.Millisecond, time.Second, sleep, isCloudRetryable, func() error {
		calls++
		return cloud.ErrUnavailable
	})
	if !errors.Is(err, cloud.ErrUnavailable) {
		t.Fatalf("expected ErrUnavailable, got %v", err)
	}
	if calls != 4 || sleeps != 3 {
		t.Fatalf("expected 4 calls and 3 sleeps, got calls=%d sleeps=%d", calls, sleeps)
	}
}
