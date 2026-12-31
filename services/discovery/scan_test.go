package discovery

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"testing"
	"time"

	"inventory/infra/cloud"
	"inventory/infra/rt"
)

type fakeRuntime struct {
	now          time.Time
	groupLimits  []int
	sleepHistory []time.Duration
}

func (f *fakeRuntime) Now(_ context.Context) time.Time { return f.now }
func (f *fakeRuntime) Sleep(_ context.Context, d time.Duration) error {
	f.sleepHistory = append(f.sleepHistory, d)
	f.now = f.now.Add(d)
	return nil
}
func (f *fakeRuntime) RunGroup(ctx context.Context, limit int, fns []func(context.Context) error) error {
	f.groupLimits = append(f.groupLimits, limit)
	var firstErr error
	for _, fn := range fns {
		if err := fn(ctx); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
func (f *fakeRuntime) Log(_ context.Context) *slog.Logger {
	return slog.New(slog.DiscardHandler)
}

type fakeCloud struct {
	regions          []string
	regionsErr       error
	volumesByRegion  map[string][]cloud.Volume
	volErrByRegion   map[string]error
	instsByRegion    map[string][]cloud.Instance
	instErrByRegion  map[string]error
	describeVolCalls int
	describeByTags   int
	describeInsts    int
	lastMaxResults   int
	lastInstIDsLen   int
	failFirstVolCall map[string]int
}

func (f *fakeCloud) Regions(_ context.Context, _ string) ([]string, error) {
	if f.regionsErr != nil {
		return nil, f.regionsErr
	}
	return f.regions, nil
}

func (f *fakeCloud) DescribeVolumes(_ context.Context, _, region string, ids []string, p cloud.Page) ([]cloud.Volume, string, error) {
	f.describeVolCalls++
	f.lastMaxResults = p.MaxResults
	if f.failFirstVolCall != nil && f.failFirstVolCall[region] > 0 {
		f.failFirstVolCall[region]--
		return nil, "", cloud.ErrThrottled
	}
	if err := f.volErrByRegion[region]; err != nil {
		return nil, "", err
	}
	all := f.volumesByRegion[region]
	if len(ids) > 0 {
		want := map[string]bool{}
		for _, id := range ids {
			want[id] = true
		}
		var out []cloud.Volume
		for _, v := range all {
			if want[v.ID] {
				out = append(out, v)
			}
		}
		return out, "", nil
	}
	return all, "", nil
}

func (f *fakeCloud) DescribeVolumesByTags(_ context.Context, _, region string, tags map[string]string, p cloud.Page) ([]cloud.Volume, string, error) {
	f.describeByTags++
	f.lastMaxResults = p.MaxResults
	if err := f.volErrByRegion[region]; err != nil {
		return nil, "", err
	}
	var out []cloud.Volume
	for _, v := range f.volumesByRegion[region] {
		match := true
		for _, k := range slices.Sorted(maps.Keys(tags)) {
			if v.Tags[k] != tags[k] {
				match = false
				break
			}
		}
		if match {
			out = append(out, v)
		}
	}
	return out, "", nil
}

func (f *fakeCloud) DescribeInstances(_ context.Context, _, region string, ids []string, p cloud.Page) ([]cloud.Instance, string, error) {
	f.describeInsts++
	f.lastMaxResults = p.MaxResults
	f.lastInstIDsLen = len(ids)
	if err := f.instErrByRegion[region]; err != nil {
		return nil, "", err
	}
	return f.instsByRegion[region], "", nil
}

func TestScanRegionsBatchesInstancesAndIsolatesFailedOrUnauthorizedRegions(t *testing.T) {
	fc := &fakeCloud{
		volumesByRegion: map[string][]cloud.Volume{
			"us-east-1": {
				{ID: "vol-1", Region: "us-east-1", AttachedTo: "i-1"},
				{ID: "vol-2", Region: "us-east-1", AttachedTo: "i-1"},
				{ID: "vol-3", Region: "us-east-1", AttachedTo: "i-2"},
			},
			"us-west-2": {
				{ID: "vol-4", Region: "us-west-2", AttachedTo: ""},
			},
		},
		instsByRegion: map[string][]cloud.Instance{
			"us-east-1": {
				{ID: "i-1", Region: "us-east-1", Type: "m5.large"},
				{ID: "i-2", Region: "us-east-1", Type: "c5.xlarge"},
			},
		},
		volErrByRegion: map[string]error{
			"eu-west-1": cloud.ErrUnauthorized,
			"ap-east-1": cloud.ErrUnavailable,
		},
		failFirstVolCall: map[string]int{
			"us-east-1": 1, // transient throttle must retry and succeed
		},
	}
	fr := &fakeRuntime{now: time.Unix(1000, 0).UTC()}
	d := &Discovery{cloud: fc, rt: fr}

	regions := []string{"us-east-1", "us-west-2", "eu-west-1", "ap-east-1"}
	results, err := d.scanRegions(context.Background(), "acct-big", regions, "")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(results) != 4 {
		t.Fatalf("expected 4 results, got %d", len(results))
	}
	// Deterministic region order preserved.
	for i, want := range regions {
		if results[i].region != want {
			t.Fatalf("results[%d].region = %q, want %q", i, results[i].region, want)
		}
	}
	// us-east-1: retried throttle, completed, and listed instances in ONE call (not 3).
	if !results[0].complete || results[0].err != nil || len(results[0].volumes) != 3 {
		t.Fatalf("us-east-1 unexpected result: %+v", results[0])
	}
	if results[0].instanceTypes["i-1"] != "m5.large" || results[0].instanceTypes["i-2"] != "c5.xlarge" {
		t.Fatalf("unexpected instance types: %+v", results[0].instanceTypes)
	}
	// us-west-2: detached-only region skips DescribeInstances completely.
	if !results[1].complete || results[1].err != nil {
		t.Fatalf("us-west-2 unexpected result: %+v", results[1])
	}
	if fc.describeInsts != 1 {
		t.Fatalf("expected exactly 1 DescribeInstances call (only us-east-1), got %d", fc.describeInsts)
	}
	if fc.lastInstIDsLen != 0 || fc.lastMaxResults != cloud.MaxResults {
		t.Fatalf("expected regional full-page DescribeInstances (ids=0, max=%d), got ids=%d max=%d", cloud.MaxResults, fc.lastInstIDsLen, fc.lastMaxResults)
	}
	// eu-west-1 (unauthorized): no error, but NOT marked complete (never swept).
	if results[2].complete || results[2].err != nil {
		t.Fatalf("unauthorized region should have complete=false, err=nil; got %+v", results[2])
	}
	// ap-east-1 (outage): error recorded and NOT marked complete (never swept).
	if results[3].complete || results[3].err == nil {
		t.Fatalf("failed region should have complete=false, err!=nil; got %+v", results[3])
	}
	if len(fr.groupLimits) != 1 || fr.groupLimits[0] != regionScanConcurrency {
		t.Fatalf("expected RunGroup with limit %d, got %v", regionScanConcurrency, fr.groupLimits)
	}
}

func TestScanRegionsStopsImmediatelyOnJobTimeout(t *testing.T) {
	fc := &fakeCloud{
		volErrByRegion: map[string]error{"us-east-1": rt.ErrJobTimeout},
	}
	fr := &fakeRuntime{}
	d := &Discovery{cloud: fc, rt: fr}

	_, err := d.scanRegions(context.Background(), "acct-big", []string{"us-east-1"}, "")
	if err != rt.ErrJobTimeout {
		t.Fatalf("expected ErrJobTimeout, got %v", err)
	}
}
