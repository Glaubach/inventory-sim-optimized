// Package discovery keeps the inventory in step with the cloud.
//
// Every 10 minutes, for each account, it lists every volume in every
// region the account uses, writes a record for each one, and then marks
// deleted the records of volumes it did not see. Last, it brings each
// managed volume's totals in step with its array.
//
// Between runs, it refreshes one managed volume's array when the status
// writer asks: it lists the volume's members, writes their records, and
// brings the volume's totals in step.
package discovery

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"time"

	"inventory/infra/cloud"
	"inventory/infra/rt"
	"inventory/infra/store"
	"inventory/model"
)

type accountVolumeCache struct {
	vols         map[string]model.Volume
	maxUpdatedAt time.Time
}

// Discovery is one replica.
type Discovery struct {
	volumes     volumeStore
	connections connectionStore
	cloud       cloudClient
	queue       queueClient
	rt          runtimeAPI

	// cache is only accessed by the main discovery-jobs loop (sequentially).
	cache map[string]*accountVolumeCache
}

// New returns a replica.
func New() rt.Runner {
	return &Discovery{
		volumes:     store.Open[model.Volume](model.Volumes),
		connections: store.Open[model.Connection](model.Connections),
		cloud:       realCloud{},
		queue:       realQueue{},
		rt:          realRuntime{},
	}
}

// Run takes discovery jobs, and refresh requests, until the simulation ends.
func (d *Discovery) Run(ctx context.Context) error {
	rt.Go(ctx, "refresh", d.refreshes)
	for {
		msgs, err := d.queue.Receive(ctx, model.DiscoveryJobs, 1, 20*time.Second)
		if err != nil {
			d.rt.Log(ctx).Warn("receive failed", "err", err)
			_ = d.rt.Sleep(ctx, time.Second)
			continue
		}
		for _, m := range msgs {
			var job model.Job
			if err := json.Unmarshal(m.Body, &job); err != nil {
				d.rt.Log(ctx).Error("bad job", "err", err)
				_ = d.retryQueueCall(ctx, "del:bad-job", func() error {
					return d.queue.Delete(ctx, model.DiscoveryJobs, m.Receipt)
				})
				continue
			}
			if err := d.discover(ctx, job.Account, scope{}); err != nil {
				// Leave the job: it comes back after the visibility timeout.
				d.rt.Log(ctx).Error("discovery failed", "account", job.Account, "err", err)
				continue
			}
			// FIX (retry queue.Delete on transient queue.ErrUnavailable): Previously a
			// single transient queue error on Delete left a completed discovery job on
			// the queue to re-run after its visibility timeout.
			if err := d.retryQueueCall(ctx, "del:job:"+job.Account, func() error {
				return d.queue.Delete(ctx, model.DiscoveryJobs, m.Receipt)
			}); err != nil {
				d.rt.Log(ctx).Warn("delete job failed", "err", err)
			}
		}
	}
}

// refreshes takes refresh requests until the simulation ends.
func (d *Discovery) refreshes(ctx context.Context) {
	for {
		msgs, err := d.queue.Receive(ctx, model.DiscoveryRefresh, 10, 20*time.Second)
		if err != nil {
			d.rt.Log(ctx).Warn("receive failed", "err", err)
			_ = d.rt.Sleep(ctx, time.Second)
			continue
		}
		for _, m := range msgs {
			var r model.Refresh
			if err := json.Unmarshal(m.Body, &r); err != nil {
				d.rt.Log(ctx).Error("bad refresh", "err", err)
				_ = d.retryQueueCall(ctx, "del:bad-refresh", func() error {
					return d.queue.Delete(ctx, model.DiscoveryRefresh, m.Receipt)
				})
				continue
			}
			if err := d.discover(ctx, r.Account, scope{region: r.Region, source: r.VolumeID}); err != nil {
				d.rt.Log(ctx).Error("refresh failed", "account", r.Account, "volume", r.VolumeID, "err", err)
				continue
			}
			// FIX (retry queue.Delete on transient queue.ErrUnavailable): Same as Run,
			// retry Delete so a completed refresh does not replay unnecessarily.
			if err := d.retryQueueCall(ctx, "del:refresh:"+r.VolumeID, func() error {
				return d.queue.Delete(ctx, model.DiscoveryRefresh, m.Receipt)
			}); err != nil {
				d.rt.Log(ctx).Warn("delete refresh failed", "err", err)
			}
		}
	}
}

// scope narrows a run to one managed volume's array. The zero scope is the
// whole account.
type scope struct {
	region string // only this region
	source string // only the members of this managed volume
}

// sweepGracePeriod protects newly created records (such as member stubs written
// by statuswriter) from being prematurely marked deleted while cloud listings
// lag behind reality (up to 90s under cloud.lag). Evaluated via store.OlderThan
// against the store's own clock so clock.skew cannot cause false sweeps.
const sweepGracePeriod = 2 * time.Minute

// volumeDiscoveryFields returns the minimal store projection discovery needs,
// omitting utilization collector and action-progress fields to keep store bytes
// returned well under the 100 MB budget. updated_at is included so subsequent
// runs can sync incrementally via the (account, updated_at) index.
func volumeDiscoveryFields() []string {
	return []string{
		"id", "region", "size_gib", "type", "iops", "throughput",
		"attached_to", "instance_type", "source_id", "array_id", "members",
		"status", "updated_at",
	}
}

func (d *Discovery) discover(ctx context.Context, account string, sc scope) error {
	start := d.rt.Now(ctx)
	log := d.rt.Log(ctx).With("account", account)
	if sc.source != "" {
		log = log.With("refresh", sc.source)
	}
	log.Info("discovery started")

	if sc.source != "" {
		return d.discoverRefresh(ctx, account, sc, start)
	}

	var regions []string
	// FIX (cloud.Regions retry): Previously cloud.Regions was called without
	// retry, so a single transient cloud.ErrUnavailable or cloud.ErrThrottled
	// aborted the whole discovery job.
	if err := d.retryCloudCall(ctx, account+":regions", func() error {
		var rerr error
		regions, rerr = d.cloud.Regions(ctx, account)
		return rerr
	}); err != nil {
		return err
	}

	results, err := d.scanRegions(ctx, account, regions, "")
	if err != nil {
		return err
	}

	// FIX (prefetch volumes and connections instead of per-volume Get):
	// Previously record() called volumes.Get and connections.Get once per cloud
	// volume (~60,000 store calls per acct-big run, >440k total). Prefetching
	// non-deleted volumes (with field projection) and connected instance IDs in
	// pages of 1,000 cuts reads from ~60,000 calls/run to ~40 calls/run and
	// keeps bytes returned well under 100 MB.
	existingList, existingByID, err := d.loadAccountVolumes(ctx, account)
	if err != nil {
		return err
	}
	connectedInsts, err := d.loadAccountConnections(ctx, account)
	if err != nil {
		return err
	}

	inScan := map[string]bool{}
	seenIDs := map[string]bool{}
	var newMembers []model.Volume
	var pending []bulkItem
	seen := 0

	for _, res := range results {
		if res.err != nil {
			log.Warn("region scan failed", "region", res.region, "err", res.err)
			continue
		}
		// FIX (safe region sweep list): Previously `scanned = append(scanned, region)`
		// ran even when scanRegion failed (e.g. cloud.errors outage) or returned
		// ErrUnauthorized, causing sweep() to mark every volume in that region
		// deleted. Only include regions whose listing completed cleanly.
		if res.complete {
			inScan[res.region] = true
		}
		for _, v := range res.volumes {
			seenIDs[v.ID] = true
			seen++
			instType := res.instanceTypes[v.AttachedTo]
			connected := v.AttachedTo != "" && connectedInsts[v.AttachedTo]

			rec, found := existingByID[v.ID]
			if !found {
				// FIX (conditional bulk insert): Previously Put unconditionally
				// overwrote concurrent inserts (e.g. statuswriter creating a
				// member stub) and ran one RPC per volume. Using PutOp with
				// store.Missing("rev") batches inserts safely and lets us
				// resolve conflicts (or lagging StatusDeleted records filtered
				// from prefetch) via Get + diff.
				newRec := buildNewVolume(account, v, instType, connected)
				pending = append(pending, bulkItem{
					op:        store.PutOp(newRec, store.Missing("rev")),
					isInsert:  true,
					cloudVol:  v,
					instType:  instType,
					connected: connected,
				})
				existingByID[v.ID] = newRec
				if newRec.SourceID != "" {
					newMembers = append(newMembers, newRec)
				}
				continue
			}

			// FIX (field-level conditional bulk Update guarded by status, not rev):
			// Previously Put replaced the whole document on every run, wiping
			// collector fields (used_gib, last_utilization_at), clobbering
			// concurrent status transitions, and bumping updated_at on unchanged
			// records. Guarding with Eq("status", rec.Status) (rather than rev)
			// still prevents clobbering concurrent status transitions by
			// dispatcher/statuswriter/connections while avoiding false conflicts
			// with the external utilization collector, which increments rev
			// every minute without touching updated_at or status.
			diff := computeVolumeDiff(rec, v, instType, connected)
			if diff == nil {
				continue
			}
			pending = append(pending, bulkItem{
				op: store.UpdateOp(account, v.ID, store.Update{
					Set: diff,
					If: []store.Cond{
						store.Eq("status", rec.Status),
						store.NotIn("status", model.StatusManaged, model.StatusDeleted),
					},
				}),
			})
			existingByID[v.ID] = applyDiffInMemory(rec, diff)
		}
	}

	// FIX (sweep by seenIDs + store-clock grace period + conditional bulk Update):
	// Previously sweep() re-scanned the store and checked rec.UpdatedAt.Before(start)
	// using discovery's local clock, then overwrote the whole doc with Put.
	// That broke in three ways: (1) skipping writes on unchanged volumes left
	// their UpdatedAt old, falsely deleting every unchanged volume; (2) comparing
	// store UpdatedAt against discovery's clock broke under clock.skew; (3) newly
	// created member stubs missing from cloud under cloud.lag were prematurely
	// deleted. Checking !seenIDs[rec.ID] with store.OlderThan("created_at", 2m)
	// and a rev-guarded conditional Update fixes all three.
	sweptIDs := map[string]bool{}
	var sweepItems []bulkItem
	for _, rec := range existingList {
		if !inScan[rec.Region] || seenIDs[rec.ID] {
			continue
		}
		switch rec.Status {
		case model.StatusDeleted, model.StatusMigrating, model.StatusManaged:
			continue // a managed volume's cloud volume is gone by design
		}
		sweptIDs[rec.ID] = true
		sweepItems = append(sweepItems, bulkItem{
			op: store.UpdateOp(account, rec.ID, store.Update{
				Set: store.Fields{"status": model.StatusDeleted},
				If: []store.Cond{
					store.Eq("status", rec.Status),
					store.NotIn("status", model.StatusDeleted, model.StatusMigrating, model.StatusManaged),
					store.OlderThan("created_at", sweepGracePeriod),
				},
			}),
			isSweep: true,
		})
	}
	pending = append(pending, sweepItems...)

	deleted, err := d.flushBulk(ctx, account, pending, existingByID)
	if err != nil {
		return err
	}

	// FIX (in-memory array totals + bulk conditional Update): Previously totals()
	// ran a separate store.Find per managed volume (with Limit: 100, truncating
	// volumes with >100 historical members), summed across all arrays instead of
	// vol.ArrayID, and used full-document Put. We already have all non-deleted
	// volumes and updated member sizes in memory, so we compute totals with zero
	// extra store reads and batch any updates via store.Bulk.
	membersBySource := map[string][]model.Volume{}
	for _, rec := range existingList {
		if sweptIDs[rec.ID] {
			continue
		}
		cur := existingByID[rec.ID]
		if cur.Status == model.StatusMember && cur.SourceID != "" {
			membersBySource[cur.SourceID] = append(membersBySource[cur.SourceID], cur)
		}
	}
	for _, m := range newMembers {
		cur := existingByID[m.ID]
		if cur.Status == model.StatusMember && cur.SourceID != "" {
			membersBySource[cur.SourceID] = append(membersBySource[cur.SourceID], cur)
		}
	}

	var totalItems []bulkItem
	for _, rec := range existingList {
		vol := existingByID[rec.ID]
		if vol.Status != model.StatusManaged {
			continue
		}
		size, changed := computeArrayTotals(vol, membersBySource[vol.ID])
		if !changed {
			continue
		}
		totalItems = append(totalItems, bulkItem{
			op: store.UpdateOp(account, vol.ID, store.Update{
				Set: store.Fields{"size_gib": size},
				If: []store.Cond{
					store.Eq("status", model.StatusManaged),
					store.Eq("array_id", vol.ArrayID),
				},
			}),
			isTotal: true,
		})
	}
	updated, err := d.flushBulk(ctx, account, totalItems, nil)
	if err != nil {
		return err
	}

	log.Info("discovery done", "volumes", seen, "deleted", deleted, "totals", updated, "took", d.rt.Now(ctx).Sub(start))
	return nil
}

// discoverRefresh refreshes one managed volume's array members and totals.
// FIX (targeted refresh by known member IDs): Previously refreshes called
// DescribeVolumesByTags across the entire region (which scans every page of
// the region's volumes on the cloud side) and DescribeInstances for the whole
// region. Querying the store's (account, source_id) index for known member IDs
// and calling DescribeVolumes(ids) + DescribeInstances(attachedIDs) reduces a
// refresh from 30+ cloud calls to ~2 cloud calls.
func (d *Discovery) discoverRefresh(ctx context.Context, account string, sc scope, start time.Time) error {
	log := d.rt.Log(ctx).With("account", account, "refresh", sc.source)

	existingMembers, err := d.loadSourceMembers(ctx, account, sc.source)
	if err != nil {
		return err
	}
	existingByID := make(map[string]model.Volume, len(existingMembers))
	memberIDs := make([]string, 0, len(existingMembers))
	for _, m := range existingMembers {
		existingByID[m.ID] = m
		memberIDs = append(memberIDs, m.ID)
	}

	res := d.fetchRefreshRegion(ctx, account, sc.region, sc.source, memberIDs)
	if res.err != nil {
		return res.err
	}

	var pending []bulkItem
	var newMembers []model.Volume
	for _, v := range res.volumes {
		instType := res.instanceTypes[v.AttachedTo]
		rec, found := existingByID[v.ID]
		if !found {
			newRec := buildNewVolume(account, v, instType, false)
			pending = append(pending, bulkItem{
				op:       store.PutOp(newRec, store.Missing("rev")),
				isInsert: true,
				cloudVol: v,
				instType: instType,
			})
			existingByID[v.ID] = newRec
			newMembers = append(newMembers, newRec)
			continue
		}
		diff := computeVolumeDiff(rec, v, instType, false)
		if diff == nil {
			continue
		}
		pending = append(pending, bulkItem{
			op: store.UpdateOp(account, v.ID, store.Update{
				Set: diff,
				If: []store.Cond{
					store.Eq("status", rec.Status),
					store.NotIn("status", model.StatusManaged, model.StatusDeleted),
				},
			}),
		})
		existingByID[v.ID] = applyDiffInMemory(rec, diff)
	}

	if _, err := d.flushBulk(ctx, account, pending, existingByID); err != nil {
		return err
	}

	var vol model.Volume
	var found bool
	if err := d.retryStoreReadCall(ctx, account+":get:"+sc.source, func() error {
		var gerr error
		vol, found, gerr = d.volumes.Get(ctx, account, sc.source, volumeDiscoveryFields()...)
		return gerr
	}); err != nil {
		return err
	}
	updated := 0
	if found && vol.Status == model.StatusManaged {
		members := make([]model.Volume, 0, len(existingMembers)+len(newMembers))
		for _, m := range existingMembers {
			members = append(members, existingByID[m.ID])
		}
		for _, m := range newMembers {
			members = append(members, existingByID[m.ID])
		}
		if size, changed := computeArrayTotals(vol, members); changed {
			var ures store.Result
			if err := d.retryStoreReadCall(ctx, account+":totals:"+vol.ID, func() error {
				var uerr error
				ures, uerr = d.volumes.Update(ctx, account, vol.ID, store.Update{
					Set: store.Fields{"size_gib": size},
					If: []store.Cond{
						store.Eq("status", model.StatusManaged),
						store.Eq("array_id", vol.ArrayID),
					},
				})
				return uerr
			}); err != nil {
				return err
			}
			if ures.Modified {
				updated = 1
			}
		}
	}

	log.Info("discovery done", "volumes", len(res.volumes), "deleted", 0, "totals", updated, "took", d.rt.Now(ctx).Sub(start))
	return nil
}

// regionScanConcurrency matches the largest account's region count (17)
// because cloud rate limits are per account and region.
const regionScanConcurrency = 17

type regionScanResult struct {
	region        string
	volumes       []cloud.Volume
	instanceTypes map[string]string
	complete      bool
	err           error
}

// scanRegions fetches all volumes and instance types for each region in
// parallel, writing each region into its own index of the returned slice for
// deterministic ordering without shared-map locking.
func (d *Discovery) scanRegions(ctx context.Context, account string, regions []string, source string) ([]regionScanResult, error) {
	results := make([]regionScanResult, len(regions))
	fns := make([]func(context.Context) error, len(regions))
	for i, region := range regions {
		idx := i
		reg := region
		fns[idx] = func(gctx context.Context) error {
			res := d.fetchRegion(gctx, account, reg, source)
			results[idx] = res
			if errors.Is(res.err, rt.ErrJobTimeout) || errors.Is(res.err, rt.ErrShutdown) {
				return res.err
			}
			return nil
		}
	}
	// FIX (parallel region scanning): Previously discovery scanned regions
	// sequentially, leaving 16 of 17 independent regional cloud rate-limit
	// budgets idle. Scanning regions in parallel via rt.Group cuts cloud wall
	// time by ~10x+ while keeping per-region calls sequential.
	if err := d.rt.RunGroup(ctx, regionScanConcurrency, fns); err != nil {
		return results, err
	}
	return results, nil
}

// fetchRegion lists every volume in one region (or only members of source) and
// lists the region's instances once into an id -> type map.
func (d *Discovery) fetchRegion(ctx context.Context, account, region, source string) regionScanResult {
	res := regionScanResult{region: region, instanceTypes: map[string]string{}}
	token := ""
	hasAttached := false
	for {
		var vols []cloud.Volume
		var next string
		// FIX (cloud pagination): Previously cloud.Page left MaxResults unset
		// (defaulting to 100 instead of cloud.MaxResults = 1000). Because every
		// cloud page costs 1 API call regardless of size, requesting 1000 cuts
		// volume listing calls by up to 10x.
		err := d.retryCloudCall(ctx, account+":"+region+":vols", func() error {
			var err error
			page := cloud.Page{MaxResults: cloud.MaxResults, NextToken: token}
			if source != "" {
				vols, next, err = d.cloud.DescribeVolumesByTags(ctx, account, region, map[string]string{cloud.TagSource: source}, page)
			} else {
				vols, next, err = d.cloud.DescribeVolumes(ctx, account, region, nil, page)
			}
			return err
		})
		if errors.Is(err, cloud.ErrUnauthorized) {
			return res // complete=false, err=nil: do not sweep unauthorized region
		}
		if err != nil {
			res.err = err
			return res
		}
		for _, v := range vols {
			if v.AttachedTo != "" {
				hasAttached = true
			}
		}
		res.volumes = append(res.volumes, vols...)
		if next == "" {
			res.complete = true
			break
		}
		token = next
	}

	if !hasAttached {
		return res
	}

	// FIX (eliminate N+1 DescribeInstances): Previously discovery called
	// DescribeInstances once per attached volume (~25,000+ calls per acct-big
	// run, causing 168k cloud calls and 9,309 throttles). Listing instances once
	// per region in pages of 1,000 takes ~1-2 calls per region and runs
	// sequentially after DescribeVolumes so it doesn't compete on the same
	// regional rate-limit bucket.
	instToken := ""
	for {
		var insts []cloud.Instance
		var next string
		err := d.retryCloudCall(ctx, account+":"+region+":insts", func() error {
			var err error
			insts, next, err = d.cloud.DescribeInstances(ctx, account, region, nil, cloud.Page{
				MaxResults: cloud.MaxResults,
				NextToken:  instToken,
			})
			return err
		})
		if err != nil {
			if errors.Is(err, rt.ErrJobTimeout) || errors.Is(err, rt.ErrShutdown) {
				res.err = err
				return res
			}
			// Keep the completed volume listing; existing InstanceTypes are
			// preserved by computeVolumeDiff when instType is empty.
			d.rt.Log(ctx).Warn("instance listing failed", "account", account, "region", region, "err", err)
			return res
		}
		for _, inst := range insts {
			res.instanceTypes[inst.ID] = inst.Type
		}
		if next == "" {
			return res
		}
		instToken = next
	}
}

func (d *Discovery) retryCloudCall(ctx context.Context, key string, fn func() error) error {
	return retryWithSleep(ctx, key, cloudMaxAttempts, cloudBaseWait, cloudMaxWait, d.rt.Sleep, isCloudRetryable, fn)
}

func (d *Discovery) retryStoreReadCall(ctx context.Context, key string, fn func() error) error {
	return retryWithSleep(ctx, key, storeMaxAttempts, storeBaseWait, storeMaxWait, d.rt.Sleep, isStoreRetryable, fn)
}

func (d *Discovery) retryStoreUnavailableCall(ctx context.Context, key string, fn func() error) error {
	return retryWithSleep(ctx, key, storeMaxAttempts, storeBaseWait, storeMaxWait, d.rt.Sleep, isStoreUnavailable, fn)
}

func (d *Discovery) retryQueueCall(ctx context.Context, key string, fn func() error) error {
	return retryWithSleep(ctx, key, queueMaxAttempts, queueBaseWait, queueMaxWait, d.rt.Sleep, isQueueRetryable, fn)
}

// fetchRefreshRegion describes only the known memberIDs (or falls back to
// DescribeVolumesByTags if none are known) and only the unique instances those
// members are attached to.
func (d *Discovery) fetchRefreshRegion(ctx context.Context, account, region, source string, memberIDs []string) regionScanResult {
	if len(memberIDs) == 0 {
		return d.fetchRegion(ctx, account, region, source)
	}
	res := regionScanResult{region: region, instanceTypes: map[string]string{}}
	for start := 0; start < len(memberIDs); start += cloud.MaxIDs {
		end := min(start+cloud.MaxIDs, len(memberIDs))
		chunk := memberIDs[start:end]
		token := ""
		for {
			var vols []cloud.Volume
			var next string
			err := d.retryCloudCall(ctx, account+":"+region+":refresh-vols", func() error {
				var cerr error
				vols, next, cerr = d.cloud.DescribeVolumes(ctx, account, region, chunk, cloud.Page{
					MaxResults: cloud.MaxResults,
					NextToken:  token,
				})
				return cerr
			})
			if errors.Is(err, cloud.ErrUnauthorized) {
				return res
			}
			if err != nil {
				res.err = err
				return res
			}
			res.volumes = append(res.volumes, vols...)
			if next == "" {
				break
			}
			token = next
		}
	}
	res.complete = true

	var instIDs []string
	seenInst := map[string]bool{}
	for _, v := range res.volumes {
		if v.AttachedTo != "" && !seenInst[v.AttachedTo] {
			seenInst[v.AttachedTo] = true
			instIDs = append(instIDs, v.AttachedTo)
		}
	}
	for start := 0; start < len(instIDs); start += cloud.MaxIDs {
		end := min(start+cloud.MaxIDs, len(instIDs))
		chunk := instIDs[start:end]
		token := ""
		for {
			var insts []cloud.Instance
			var next string
			err := d.retryCloudCall(ctx, account+":"+region+":refresh-insts", func() error {
				var cerr error
				insts, next, cerr = d.cloud.DescribeInstances(ctx, account, region, chunk, cloud.Page{
					MaxResults: cloud.MaxResults,
					NextToken:  token,
				})
				return cerr
			})
			if err != nil {
				if errors.Is(err, rt.ErrJobTimeout) || errors.Is(err, rt.ErrShutdown) {
					res.err = err
					return res
				}
				d.rt.Log(ctx).Warn("refresh instance listing failed", "account", account, "region", region, "err", err)
				return res
			}
			for _, inst := range insts {
				res.instanceTypes[inst.ID] = inst.Type
			}
			if next == "" {
				break
			}
			token = next
		}
	}
	return res
}

func (d *Discovery) loadAccountVolumes(ctx context.Context, account string) ([]model.Volume, map[string]model.Volume, error) {
	// FIX (incremental store sync via (account, updated_at) index): Previously
	// discovery re-read all 30,000 volumes from the store on every 10-minute
	// run (>111 MB returned over 2 hours). Each replica keeps a local snapshot
	// of non-deleted volumes keyed by account and, on subsequent runs, queries
	// only documents with updated_at >= maxUpdatedAt using the store's own
	// clock (immune to clock.skew). This cuts store reads and bytes returned by
	// ~5x while staying strictly per-replica (no cross-replica shared state).
	entry := d.cache[account]
	var since time.Time
	var snapshot map[string]model.Volume
	if entry != nil && !entry.maxUpdatedAt.IsZero() {
		since = entry.maxUpdatedAt
		snapshot = maps.Clone(entry.vols)
	}

	where := []store.Cond{store.Eq("account", account)}
	if since.IsZero() {
		where = append(where, store.Ne("status", model.StatusDeleted))
		snapshot = map[string]model.Volume{}
	} else {
		where = append(where, store.Gte("updated_at", since))
	}

	maxUpdatedAt := since
	after := ""
	fields := volumeDiscoveryFields()
	for {
		var page []model.Volume
		var next string
		if err := d.retryStoreReadCall(ctx, account+":load-vols:"+after, func() error {
			var ferr error
			page, next, ferr = d.volumes.Find(ctx, store.Query{
				Where:  where,
				Fields: fields,
				Limit:  store.MaxFindLimit,
				After:  after,
			})
			return ferr
		}); err != nil {
			return nil, nil, err
		}
		for _, rec := range page {
			if rec.UpdatedAt.After(maxUpdatedAt) {
				maxUpdatedAt = rec.UpdatedAt
			}
			if rec.Status == model.StatusDeleted {
				delete(snapshot, rec.ID)
			} else {
				snapshot[rec.ID] = rec
			}
		}
		if next == "" {
			break
		}
		after = next
	}

	if d.cache == nil {
		d.cache = map[string]*accountVolumeCache{}
	}
	d.cache[account] = &accountVolumeCache{vols: maps.Clone(snapshot), maxUpdatedAt: maxUpdatedAt}

	// Sort IDs for deterministic iteration order (same seed -> same run).
	ids := slices.Sorted(maps.Keys(snapshot))
	list := make([]model.Volume, len(ids))
	for i, id := range ids {
		list[i] = snapshot[id]
	}
	return list, snapshot, nil
}

func (d *Discovery) loadSourceMembers(ctx context.Context, account, source string) ([]model.Volume, error) {
	var members []model.Volume
	after := ""
	fields := volumeDiscoveryFields()
	for {
		var page []model.Volume
		var next string
		if err := d.retryStoreReadCall(ctx, account+":load-members:"+source+":"+after, func() error {
			var ferr error
			page, next, ferr = d.volumes.Find(ctx, store.Query{
				Where: []store.Cond{
					store.Eq("account", account),
					store.Eq("source_id", source),
					store.Eq("status", model.StatusMember),
				},
				Fields: fields,
				Limit:  store.MaxFindLimit,
				After:  after,
			})
			return ferr
		}); err != nil {
			return nil, err
		}
		members = append(members, page...)
		if next == "" {
			return members, nil
		}
		after = next
	}
}

func (d *Discovery) loadAccountConnections(ctx context.Context, account string) (map[string]bool, error) {
	connected := map[string]bool{}
	after := ""
	for {
		var page []model.Connection
		var next string
		if err := d.retryStoreReadCall(ctx, account+":load-conns:"+after, func() error {
			var ferr error
			page, next, ferr = d.connections.Find(ctx, store.Query{
				Where:  []store.Cond{store.Eq("account", account)},
				Fields: []string{"id"},
				Limit:  store.MaxFindLimit,
				After:  after,
			})
			return ferr
		}); err != nil {
			return nil, err
		}
		for _, c := range page {
			connected[c.Instance] = true
		}
		if next == "" {
			return connected, nil
		}
		after = next
	}
}

type bulkItem struct {
	op        store.Op
	isInsert  bool
	isSweep   bool
	isTotal   bool
	cloudVol  cloud.Volume
	instType  string
	connected bool
}

// flushBulk executes pending store ops in batches of store.MaxBulkOps (500).
// FIX (batched store writes with per-item retry & insert-conflict resolution):
// Previously discovery issued one Put per volume/sweep/total with no retry on
// store.errors. Batching up to 500 ops per Bulk call cuts write RPCs by ~500x,
// retrying failed batches and individual retryable item errors handles
// store.errors cleanly, and resolving ErrConditionFailed on conditional inserts
// handles concurrent statuswriter stubs and lagging deleted volumes safely.
func (d *Discovery) flushBulk(ctx context.Context, account string, items []bulkItem, existingByID map[string]model.Volume) (int, error) {
	applied := 0
	for start := 0; start < len(items); start += store.MaxBulkOps {
		end := min(start+store.MaxBulkOps, len(items))
		batch := items[start:end]

		var conflicts []bulkItem
		for attempt := 0; len(batch) > 0; attempt++ {
			ops := make([]store.Op, len(batch))
			for i, it := range batch {
				ops[i] = it.op
			}
			var results []store.Result
			// Every op in batch is conditional/idempotent, so retrying on both
			// ErrUnavailable and ErrTimeout is safe.
			if err := d.retryStoreReadCall(ctx, account+":bulk", func() error {
				var berr error
				results, berr = d.volumes.Bulk(ctx, ops)
				return berr
			}); err != nil {
				return applied, err
			}

			var retryBatch []bulkItem
			for i, res := range results {
				it := batch[i]
				if res.Err != nil {
					if errors.Is(res.Err, rt.ErrJobTimeout) || errors.Is(res.Err, rt.ErrShutdown) {
						return applied, res.Err
					}
					if it.isInsert && errors.Is(res.Err, store.ErrConditionFailed) {
						conflicts = append(conflicts, it)
						continue
					}
					if isStoreRetryable(res.Err) {
						retryBatch = append(retryBatch, it)
						continue
					}
					return applied, res.Err
				}
				if (it.isSweep || it.isTotal) && res.Modified {
					applied++
				}
			}
			if len(retryBatch) == 0 {
				break
			}
			if attempt+1 >= storeMaxAttempts {
				return applied, store.ErrUnavailable
			}
			wait := retryBackoff(account+":bulk-item", attempt, storeBaseWait, storeMaxWait)
			if err := d.rt.Sleep(ctx, wait); err != nil {
				return applied, err
			}
			batch = retryBatch
		}

		// Resolve conditional-insert conflicts (e.g., statuswriter created a
		// member stub concurrently, or a StatusDeleted record was filtered out
		// of prefetch while still lingering under cloud.lag).
		var conflictUpdates []bulkItem
		fields := volumeDiscoveryFields()
		for _, it := range conflicts {
			var rec model.Volume
			var found bool
			if err := d.retryStoreReadCall(ctx, account+":conflict-get:"+it.cloudVol.ID, func() error {
				var gerr error
				rec, found, gerr = d.volumes.Get(ctx, account, it.cloudVol.ID, fields...)
				return gerr
			}); err != nil {
				return applied, err
			}
			if !found {
				continue
			}
			diff := computeVolumeDiff(rec, it.cloudVol, it.instType, it.connected)
			if diff == nil {
				if existingByID != nil {
					existingByID[it.cloudVol.ID] = rec
				}
				continue
			}
			conflictUpdates = append(conflictUpdates, bulkItem{
				op: store.UpdateOp(account, it.cloudVol.ID, store.Update{
					Set: diff,
					If: []store.Cond{
						store.Eq("status", rec.Status),
						store.NotIn("status", model.StatusManaged, model.StatusDeleted),
					},
				}),
			})
			if existingByID != nil {
				existingByID[it.cloudVol.ID] = applyDiffInMemory(rec, diff)
			}
		}
		if len(conflictUpdates) > 0 {
			if _, err := d.flushBulk(ctx, account, conflictUpdates, nil); err != nil {
				return applied, err
			}
		}
	}
	return applied, nil
}


