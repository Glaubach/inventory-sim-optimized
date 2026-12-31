package discovery

import (
	"context"
	"errors"
	"hash/fnv"
	"strconv"
	"time"

	"inventory/infra/cloud"
	"inventory/infra/queue"
	"inventory/infra/rt"
	"inventory/infra/store"
)

// FIX (retry & backoff): Previously, discovery only retried cloud calls 5 times
// with unjittered 500ms..8s sleeps, did not retry cloud.Regions at all, and had
// no retries for transient store or queue errors. Under cloud.throttle,
// cloud.errors, store.errors, or queue.errors, a brief blip or synchronized
// retry wave aborted the entire job. We add capped exponential backoff with
// deterministic hash/fnv jitter (svccheck-safe and seed-reproducible) and
// distinct retry helpers for cloud, store, and queue calls, aborting
// immediately on rt.ErrJobTimeout or rt.ErrShutdown.
const (
	cloudMaxAttempts = 8
	cloudBaseWait    = 250 * time.Millisecond
	cloudMaxWait     = 8 * time.Second

	storeMaxAttempts = 6
	storeBaseWait    = 100 * time.Millisecond
	storeMaxWait     = 2 * time.Second

	queueMaxAttempts = 6
	queueBaseWait    = 100 * time.Millisecond
	queueMaxWait     = 2 * time.Second
)

func isCloudRetryable(err error) bool {
	return errors.Is(err, cloud.ErrThrottled) || errors.Is(err, cloud.ErrUnavailable)
}

func isStoreRetryable(err error) bool {
	return errors.Is(err, store.ErrUnavailable) || errors.Is(err, store.ErrTimeout)
}

func isStoreUnavailable(err error) bool {
	return errors.Is(err, store.ErrUnavailable)
}

func isQueueRetryable(err error) bool {
	return errors.Is(err, queue.ErrUnavailable)
}

// retryBackoff computes a capped exponential delay with deterministic jitter in
// [0.5*exp, 1.0*exp] derived from key and attempt via hash/fnv.
func retryBackoff(key string, attempt int, base, maxWait time.Duration) time.Duration {
	if attempt < 0 {
		attempt = 0
	}
	wait := base
	for i := 0; i < attempt && wait < maxWait; i++ {
		wait *= 2
		if wait > maxWait {
			wait = maxWait
		}
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(key))
	var buf [24]byte
	_, _ = h.Write(strconv.AppendInt(buf[:0], int64(attempt), 10))
	// Spread deterministically across [wait/2, wait].
	half := wait / 2
	if half <= 0 {
		return wait
	}
	jitter := time.Duration(h.Sum64() % uint64(half+1))
	return half + jitter
}

func retryWithSleep(
	ctx context.Context,
	key string,
	maxAttempts int,
	base, maxWait time.Duration,
	sleep func(context.Context, time.Duration) error,
	isRetryable func(error) bool,
	fn func() error,
) error {
	var err error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		err = fn()
		if err == nil {
			return nil
		}
		if errors.Is(err, rt.ErrJobTimeout) || errors.Is(err, rt.ErrShutdown) || !isRetryable(err) {
			return err
		}
		if attempt+1 == maxAttempts {
			return err
		}
		wait := retryBackoff(key, attempt, base, maxWait)
		if serr := sleep(ctx, wait); serr != nil {
			return serr
		}
	}
	return err
}

func retryCloud(ctx context.Context, key string, fn func() error) error {
	return retryWithSleep(ctx, key, cloudMaxAttempts, cloudBaseWait, cloudMaxWait, rt.Sleep, isCloudRetryable, fn)
}

func retryStoreRead(ctx context.Context, key string, fn func() error) error {
	return retryWithSleep(ctx, key, storeMaxAttempts, storeBaseWait, storeMaxWait, rt.Sleep, isStoreRetryable, fn)
}

func retryStoreUnavailable(ctx context.Context, key string, fn func() error) error {
	return retryWithSleep(ctx, key, storeMaxAttempts, storeBaseWait, storeMaxWait, rt.Sleep, isStoreUnavailable, fn)
}

func retryQueue(ctx context.Context, key string, fn func() error) error {
	return retryWithSleep(ctx, key, queueMaxAttempts, queueBaseWait, queueMaxWait, rt.Sleep, isQueueRetryable, fn)
}
