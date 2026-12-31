package discovery

import (
	"context"
	"log/slog"
	"time"

	"inventory/infra/cloud"
	"inventory/infra/queue"
	"inventory/infra/rt"
	"inventory/infra/store"
	"inventory/model"
)

// Thin internal interfaces over infra/* so discovery orchestration and fault
// handling can be unit-tested with deterministic in-memory fakes while New()
// wires the real infra packages directly.

type cloudClient interface {
	Regions(ctx context.Context, account string) ([]string, error)
	DescribeVolumes(ctx context.Context, account, region string, ids []string, p cloud.Page) ([]cloud.Volume, string, error)
	DescribeVolumesByTags(ctx context.Context, account, region string, tags map[string]string, p cloud.Page) ([]cloud.Volume, string, error)
	DescribeInstances(ctx context.Context, account, region string, ids []string, p cloud.Page) ([]cloud.Instance, string, error)
}

type volumeStore interface {
	Get(ctx context.Context, account, id string, fields ...string) (model.Volume, bool, error)
	Find(ctx context.Context, q store.Query) ([]model.Volume, string, error)
	Put(ctx context.Context, doc model.Volume, cond ...store.Cond) (model.Volume, error)
	Update(ctx context.Context, account, id string, u store.Update) (store.Result, error)
	Bulk(ctx context.Context, ops []store.Op) ([]store.Result, error)
}

type connectionStore interface {
	Get(ctx context.Context, account, id string, fields ...string) (model.Connection, bool, error)
	Find(ctx context.Context, q store.Query) ([]model.Connection, string, error)
}

type queueClient interface {
	Receive(ctx context.Context, q string, max int, wait time.Duration) ([]queue.Message, error)
	Send(ctx context.Context, q string, e queue.Entry) error
	Delete(ctx context.Context, q, receipt string) error
	DeleteBatch(ctx context.Context, q string, receipts []string) error
}

type runtimeAPI interface {
	Now(ctx context.Context) time.Time
	Sleep(ctx context.Context, d time.Duration) error
	RunGroup(ctx context.Context, limit int, fns []func(context.Context) error) error
	Log(ctx context.Context) *slog.Logger
}

type realCloud struct{}

func (realCloud) Regions(ctx context.Context, account string) ([]string, error) {
	return cloud.Regions(ctx, account)
}
func (realCloud) DescribeVolumes(ctx context.Context, account, region string, ids []string, p cloud.Page) ([]cloud.Volume, string, error) {
	return cloud.DescribeVolumes(ctx, account, region, ids, p)
}
func (realCloud) DescribeVolumesByTags(ctx context.Context, account, region string, tags map[string]string, p cloud.Page) ([]cloud.Volume, string, error) {
	return cloud.DescribeVolumesByTags(ctx, account, region, tags, p)
}
func (realCloud) DescribeInstances(ctx context.Context, account, region string, ids []string, p cloud.Page) ([]cloud.Instance, string, error) {
	return cloud.DescribeInstances(ctx, account, region, ids, p)
}

type realQueue struct{}

func (realQueue) Receive(ctx context.Context, q string, max int, wait time.Duration) ([]queue.Message, error) {
	return queue.Receive(ctx, q, max, wait)
}
func (realQueue) Send(ctx context.Context, q string, e queue.Entry) error {
	return queue.Send(ctx, q, e)
}
func (realQueue) Delete(ctx context.Context, q, receipt string) error {
	return queue.Delete(ctx, q, receipt)
}
func (realQueue) DeleteBatch(ctx context.Context, q string, receipts []string) error {
	return queue.DeleteBatch(ctx, q, receipts)
}

type realRuntime struct{}

func (realRuntime) Now(ctx context.Context) time.Time { return rt.Now(ctx) }
func (realRuntime) Sleep(ctx context.Context, d time.Duration) error {
	return rt.Sleep(ctx, d)
}
func (realRuntime) RunGroup(ctx context.Context, limit int, fns []func(context.Context) error) error {
	g := rt.NewGroup(ctx, limit)
	for _, fn := range fns {
		g.Go(ctx, fn)
	}
	return g.Wait(ctx)
}
func (realRuntime) Log(ctx context.Context) *slog.Logger { return rt.Log(ctx) }
