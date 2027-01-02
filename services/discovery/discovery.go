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
	"hash/fnv"
	"maps"
	"slices"
	"strconv"
	"time"

	"inventory/infra/cloud"
	"inventory/infra/queue"
	"inventory/infra/rt"
	"inventory/infra/store"
	"inventory/model"
)

type volumeCache struct {
	vols         map[string]model.Volume
	maxUpdatedAt time.Time
}

// Discovery is one replica.
type Discovery struct {
	volumes     *store.Collection[model.Volume]
	connections *store.Collection[model.Connection]
	// cache is per-replica and accessed only by the sequential discovery-jobs loop.
	cache map[string]*volumeCache
}

// New returns a replica.
func New() rt.Runner {
	return &Discovery{
		volumes:     store.Open[model.Volume](model.Volumes),
		connections: store.Open[model.Connection](model.Connections),
	}
}

// Run takes discovery jobs, and refresh requests, until the simulation ends.
func (d *Discovery) Run(ctx context.Context) error {
	rt.Go(ctx, "refresh", d.refreshes)
	for {
		msgs, err := queue.Receive(ctx, model.DiscoveryJobs, 1, 20*time.Second)
		if err != nil {
			rt.Log(ctx).Warn("receive failed", "err", err)
			_ = rt.Sleep(ctx, time.Second)
			continue
		}
		for _, m := range msgs {
			var job model.Job
			if err := json.Unmarshal(m.Body, &job); err != nil {
				rt.Log(ctx).Error("bad job", "err", err)
				_ = queue.Delete(ctx, model.DiscoveryJobs, m.Receipt)
				continue
			}
			if err := d.discover(ctx, job.Account, scope{}); err != nil {
				// Leave the job: it comes back after the visibility timeout.
				rt.Log(ctx).Error("discovery failed", "account", job.Account, "err", err)
				continue
			}
			if err := queue.Delete(ctx, model.DiscoveryJobs, m.Receipt); err != nil {
				rt.Log(ctx).Warn("delete job failed", "err", err)
			}
		}
	}
}

// refreshes takes refresh requests until the simulation ends.
func (d *Discovery) refreshes(ctx context.Context) {
	for {
		msgs, err := queue.Receive(ctx, model.DiscoveryRefresh, 10, 20*time.Second)
		if err != nil {
			rt.Log(ctx).Warn("receive failed", "err", err)
			_ = rt.Sleep(ctx, time.Second)
			continue
		}
		for _, m := range msgs {
			var r model.Refresh
			if err := json.Unmarshal(m.Body, &r); err != nil {
				rt.Log(ctx).Error("bad refresh", "err", err)
				_ = queue.Delete(ctx, model.DiscoveryRefresh, m.Receipt)
				continue
			}
			if err := d.discover(ctx, r.Account, scope{region: r.Region, source: r.VolumeID}); err != nil {
				rt.Log(ctx).Error("refresh failed", "account", r.Account, "volume", r.VolumeID, "err", err)
				continue
			}
			if err := queue.Delete(ctx, model.DiscoveryRefresh, m.Receipt); err != nil {
				rt.Log(ctx).Warn("delete refresh failed", "err", err)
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

func (d *Discovery) discover(ctx context.Context, account string, sc scope) error {
	start := rt.Now(ctx)
	log := rt.Log(ctx).With("account", account)
	if sc.source != "" {
		log = log.With("refresh", sc.source)
	}
	log.Info("discovery started")

	regions := []string{sc.region}
	if sc.region == "" {
		// FIX (retry cloud.Regions): Previously cloud.Regions was called without
		// retry, so a single transient cloud error aborted the whole job.
		if err := retry(ctx, account+":regions", func() error {
			var rerr error
			regions, rerr = cloud.Regions(ctx, account)
			return rerr
		}); err != nil {
			return err
		}
	}

	// FIX (targeted refresh + prefetch volumes & connections + Bulk writes):
	// Previously record() called volumes.Get, connections.Get, and volumes.Put
	// once per volume (~60k store calls per acct-big run), and refreshes scanned
	// the entire region via DescribeVolumesByTags. We prefetch existing volumes
	// (with projection and per-replica (account, updated_at) incremental sync)
	// and connected instance IDs in pages of 1,000, target refreshes by known
	// member IDs, skip unchanged records, and batch writes with store.Bulk.
	var refreshIDs []string
	var existingList []model.Volume
	var existingByID map[string]model.Volume
	var connectedInsts map[string]bool
	var err error
	if sc.source != "" {
		existingList, existingByID, err = d.loadSourceMembers(ctx, account, sc.source)
		if err != nil {
			return err
		}
		for _, m := range existingList {
			refreshIDs = append(refreshIDs, m.ID)
		}
	} else {
		// FIX (load store records before listing cloud): Previously cloud
		// regions were scanned before loadAccountVolumes, so a volume created
		// after a region's scan finished could appear in existingList without
		// being in seenIDs and get wrongly swept on a slow/throttled run (>2m).
		if existingList, existingByID, err = d.loadAccountVolumes(ctx, account); err != nil {
			return err
		}
		if connectedInsts, err = d.loadAccountConnections(ctx, account); err != nil {
			return err
		}
	}

	results := make([]regionResult, len(regions))
	g := rt.NewGroup(ctx, 17)
	for i, region := range regions {
		idx, reg := i, region
		g.Go(ctx, func(gctx context.Context) error {
			res := d.fetchRegion(gctx, account, reg, sc.source, refreshIDs)
			results[idx] = res
			if errors.Is(res.err, rt.ErrJobTimeout) || errors.Is(res.err, rt.ErrShutdown) {
				return res.err
			}
			return nil
		})
	}
	if err := g.Wait(ctx); err != nil {
		return err
	}

	var scanned []string
	seenIDs := map[string]bool{}
	var ops []store.Op
	var insertVols []insertConflict
	var newMembers []model.Volume
	var firstRegionErr error
	seen := 0
	for _, res := range results {
		if res.err != nil {
			log.Warn("region scan failed", "region", res.region, "err", res.err)
			if firstRegionErr == nil {
				firstRegionErr = res.err
			}
			continue
		}
		for _, v := range res.volumes {
			seenIDs[v.ID] = true
			seen++
			instType := res.instanceTypes[v.AttachedTo]
			connected := v.AttachedTo != "" && connectedInsts[v.AttachedTo]
			rec, found := existingByID[v.ID]
			if !found {
				newRec := newVolumeRecord(account, v, instType, connected)
				ops = append(ops, store.PutOp(newRec, store.Missing("rev")))
				insertVols = append(insertVols, insertConflict{idx: len(ops) - 1, vol: v, instType: instType, connected: connected})
				existingByID[v.ID] = newRec
				if newRec.SourceID != "" {
					newMembers = append(newMembers, newRec)
				}
				continue
			}
			if diff := diffVolume(rec, v, instType, connected); diff != nil {
				// FIX (discovery optimistic concurrency via cloud_rev):
				// Previously updates only guarded on status, allowing two
				// concurrent discovery runs to overwrite each other's newer
				// attached_to/region/size_gib/iops. Guarding on cloud_rev and
				// incrementing it on each write prevents stale snapshots from
				// clobbering newer cloud state without conflicting with the
				// utilization collector's rev bumps.
				diff["cloud_rev"] = rec.CloudRev + 1
				ops = append(ops, store.UpdateOp(account, v.ID, store.Update{
					Set: diff,
					If:  []store.Cond{store.Eq("status", rec.Status), store.NotIn("status", model.StatusManaged, model.StatusDeleted), cloudRevCond(rec.CloudRev)},
				}))
				existingByID[v.ID] = applyDiff(rec, diff)
			}
		}
		// FIX (only sweep cleanly-scanned regions): Previously failed or
		// unauthorized regions were still appended to scanned, causing sweep()
		// to mark all their volumes deleted.
		if res.complete {
			scanned = append(scanned, res.region)
		}
	}
	if _, err := d.flushOps(ctx, account, ops, insertVols, existingByID); err != nil {
		return err
	}
	deleted := 0
	if sc.source == "" { // a refresh saw one array, not the region
		if deleted, err = d.sweep(ctx, account, scanned, existingList, existingByID, seenIDs); err != nil {
			return err
		}
	}
	updated, err := d.totals(ctx, account, sc.source, existingList, existingByID, newMembers)
	if err != nil {
		return err
	}
	log.Info("discovery done", "volumes", seen, "deleted", deleted, "totals", updated, "took", rt.Now(ctx).Sub(start))
	// FIX (return temporary regional cloud errors after preserving completed
	// regions): Unauthorized regions return err=nil (not swept, not retried),
	// job timeouts propagate immediately from g.Wait, and temporary cloud errors
	// flush all completed regions' work first and then return an error so the
	// account job is retried rather than deleted from the queue.
	return firstRegionErr
}

type insertConflict struct {
	idx       int
	vol       cloud.Volume
	instType  string
	connected bool
}

type regionResult struct {
	region        string
	volumes       []cloud.Volume
	instanceTypes map[string]string
	complete      bool
	err           error
}

// fetchRegion lists every volume in one region (or only members of source) and
// fetches instance types once for the region instead of per volume.
func (d *Discovery) fetchRegion(ctx context.Context, account, region, source string, memberIDs []string) regionResult {
	res := regionResult{region: region, instanceTypes: map[string]string{}}
	hasAttached := false

	// FIX (chunk ID lists by cloud.MaxIDs = 1000): Previously targeted refresh
	// passed memberIDs and attached instance IDs directly to DescribeVolumes /
	// DescribeInstances, which fails with cloud.ErrInvalid if >1000 IDs exist.
	var idChunks [][]string
	if source != "" && len(memberIDs) > 0 {
		for start := 0; start < len(memberIDs); start += cloud.MaxIDs {
			idChunks = append(idChunks, memberIDs[start:min(start+cloud.MaxIDs, len(memberIDs))])
		}
	} else {
		idChunks = [][]string{nil}
	}
	for _, chunk := range idChunks {
		token := ""
		for {
			var vols []cloud.Volume
			var next string
			err := retry(ctx, account+":"+region+":vols", func() error {
				var err error
				page := cloud.Page{MaxResults: cloud.MaxResults, NextToken: token}
				switch {
				case source != "" && len(chunk) > 0:
					vols, next, err = cloud.DescribeVolumes(ctx, account, region, chunk, page)
				case source != "":
					vols, next, err = cloud.DescribeVolumesByTags(ctx, account, region, map[string]string{cloud.TagSource: source}, page)
				default:
					vols, next, err = cloud.DescribeVolumes(ctx, account, region, nil, page)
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
				break
			}
			token = next
		}
	}
	res.complete = true
	if !hasAttached {
		return res
	}
	// Batch DescribeInstances once per region (or by unique IDs for a refresh).
	if source != "" {
		var ids []string
		seenInst := map[string]bool{}
		for _, v := range res.volumes {
			if v.AttachedTo != "" && !seenInst[v.AttachedTo] {
				seenInst[v.AttachedTo] = true
				ids = append(ids, v.AttachedTo)
			}
		}
		for start := 0; start < len(ids); start += cloud.MaxIDs {
			chunk := ids[start:min(start+cloud.MaxIDs, len(ids))]
			token := ""
			for {
				var insts []cloud.Instance
				var next string
				err := retry(ctx, account+":"+region+":insts", func() error {
					var cerr error
					insts, next, cerr = cloud.DescribeInstances(ctx, account, region, chunk, cloud.Page{MaxResults: cloud.MaxResults, NextToken: token})
					return cerr
				})
				if err != nil {
					// FIX (propagate DescribeInstances cloud errors): Previously
					// non-timeout DescribeInstances errors were swallowed, leaving
					// newly attached volumes with empty InstanceType until the next
					// scheduled run. Marking res.err ensures the job retries while
					// preserving other completed regions.
					res.complete = false
					res.err = err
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
	instToken := ""
	for {
		var insts []cloud.Instance
		var next string
		err := retry(ctx, account+":"+region+":insts", func() error {
			var cerr error
			insts, next, cerr = cloud.DescribeInstances(ctx, account, region, nil, cloud.Page{MaxResults: cloud.MaxResults, NextToken: instToken})
			return cerr
		})
		if err != nil {
			// FIX (propagate DescribeInstances cloud errors): Same as refresh,
			// do not silently accept a region whose instance listing failed.
			res.complete = false
			res.err = err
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

func discoveryFields() []string {
	return []string{"id", "region", "size_gib", "type", "iops", "throughput", "attached_to", "instance_type", "source_id", "array_id", "members", "status", "updated_at", "cloud_rev"}
}

func cloudRevCond(rev int64) store.Cond {
	if rev == 0 {
		return store.Missing("cloud_rev")
	}
	return store.Eq("cloud_rev", rev)
}

func (d *Discovery) loadAccountVolumes(ctx context.Context, account string) ([]model.Volume, map[string]model.Volume, error) {
	loadStart := rt.Now(ctx)
	entry := d.cache[account]
	var since time.Time
	snapshot := map[string]model.Volume{}
	where := []store.Cond{store.Eq("account", account)}
	if entry != nil && !entry.maxUpdatedAt.IsZero() {
		since = entry.maxUpdatedAt
		snapshot = maps.Clone(entry.vols)
		where = append(where, store.Gte("updated_at", since))
	} else {
		where = append(where, store.Ne("status", model.StatusDeleted))
	}
	maxUpdatedAt := since
	after := ""
	for {
		var page []model.Volume
		var next string
		if err := retryStore(ctx, account+":load-vols", func() error {
			var ferr error
			page, next, ferr = d.volumes.Find(ctx, store.Query{Where: where, Fields: discoveryFields(), Limit: store.MaxFindLimit, After: after})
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
	// FIX (rewind cache watermark by pagination duration + margin): Previously
	// maxUpdatedAt stored the newest UpdatedAt seen across all pages. Under
	// store.slow, a write to an earlier page during pagination could have an
	// UpdatedAt older than a later page's UpdatedAt and be missed permanently.
	// Since maxUpdatedAt <= T_lastPage <= T_firstPage + loadDuration, rewinding
	// by loadDuration + 5s guarantees every in-flight write during pagination
	// is re-read on the next run while keeping incremental sync well under 100 MB.
	watermark := maxUpdatedAt
	if !watermark.IsZero() {
		loadDuration := rt.Now(ctx).Sub(loadStart)
		if loadDuration < 0 {
			loadDuration = 0
		}
		watermark = watermark.Add(-loadDuration - 5*time.Second)
	}
	if d.cache == nil {
		d.cache = map[string]*volumeCache{}
	}
	d.cache[account] = &volumeCache{vols: maps.Clone(snapshot), maxUpdatedAt: watermark}
	ids := slices.Sorted(maps.Keys(snapshot))
	list := make([]model.Volume, len(ids))
	for i, id := range ids {
		list[i] = snapshot[id]
	}
	return list, snapshot, nil
}

func (d *Discovery) loadSourceMembers(ctx context.Context, account, source string) ([]model.Volume, map[string]model.Volume, error) {
	var list []model.Volume
	byID := map[string]model.Volume{}
	after := ""
	for {
		var page []model.Volume
		var next string
		if err := retryStore(ctx, account+":load-members", func() error {
			var ferr error
			page, next, ferr = d.volumes.Find(ctx, store.Query{
				Where:  []store.Cond{store.Eq("account", account), store.Eq("source_id", source), store.Eq("status", model.StatusMember)},
				Fields: discoveryFields(), Limit: store.MaxFindLimit, After: after,
			})
			return ferr
		}); err != nil {
			return nil, nil, err
		}
		for _, rec := range page {
			list = append(list, rec)
			byID[rec.ID] = rec
		}
		if next == "" {
			return list, byID, nil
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
		if err := retryStore(ctx, account+":load-conns", func() error {
			var ferr error
			page, next, ferr = d.connections.Find(ctx, store.Query{
				Where: []store.Cond{store.Eq("account", account)}, Fields: []string{"id"}, Limit: store.MaxFindLimit, After: after,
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

func resolveStatus(rec model.Volume, found bool, v cloud.Volume, connected bool) model.Status {
	if v.Tags[cloud.TagSource] != "" {
		if found && rec.Status == model.StatusDeleted {
			return model.StatusDeleted // never resurrect retired members
		}
		return model.StatusMember
	}
	// FIX (allow wrongly deleted normal volumes to recover): Previously
	// StatusDeleted was kept permanent for all volumes, unlike main. Only
	// retired members (TagSource != "") should stay permanently deleted; a
	// normal volume present in the cloud recomputes its live status.
	if found && (rec.Status == model.StatusMigrating || rec.Status == model.StatusManaged) {
		return rec.Status
	}
	if v.AttachedTo == "" {
		return model.StatusDetached
	}
	if connected {
		return model.StatusMonitored
	}
	return model.StatusUnmonitored
}

func newVolumeRecord(account string, v cloud.Volume, instType string, connected bool) model.Volume {
	rec := model.Volume{
		Account: account, ID: v.ID, Region: v.Region, SizeGiB: v.SizeGiB, Type: v.Type,
		IOPS: v.IOPS, Throughput: v.Throughput, AttachedTo: v.AttachedTo, InstanceType: instType,
		Status: resolveStatus(model.Volume{}, false, v, connected), CloudRev: 1,
	}
	if v.AttachedTo == "" {
		rec.InstanceType = ""
	}
	if src := v.Tags[cloud.TagSource]; src != "" {
		rec.SourceID, rec.ArrayID = src, v.Tags[cloud.TagArray]
	}
	return rec
}

func diffVolume(rec model.Volume, v cloud.Volume, instType string, connected bool) store.Fields {
	// Keep managed records untouched and never resurrect retired members.
	if rec.Status == model.StatusManaged || (rec.Status == model.StatusDeleted && v.Tags[cloud.TagSource] != "") {
		return nil
	}
	desiredInst := ""
	if v.AttachedTo != "" {
		if instType != "" {
			desiredInst = instType
		} else if rec.AttachedTo == v.AttachedTo {
			desiredInst = rec.InstanceType
		}
	}
	diff := store.Fields{}
	if rec.Region != v.Region {
		diff["region"] = v.Region
	}
	if v.Tags[cloud.TagSource] != "" || rec.ArrayID == "" {
		if rec.SizeGiB != v.SizeGiB {
			diff["size_gib"] = v.SizeGiB
		}
		if rec.Type != v.Type {
			diff["type"] = v.Type
		}
		if rec.IOPS != v.IOPS {
			diff["iops"] = v.IOPS
		}
		if rec.Throughput != v.Throughput {
			diff["throughput"] = v.Throughput
		}
	}
	if rec.AttachedTo != v.AttachedTo {
		diff["attached_to"] = v.AttachedTo
	}
	if rec.InstanceType != desiredInst {
		diff["instance_type"] = desiredInst
	}
	if src := v.Tags[cloud.TagSource]; src != "" {
		if rec.SourceID != src {
			diff["source_id"] = src
		}
		if arr := v.Tags[cloud.TagArray]; rec.ArrayID != arr {
			diff["array_id"] = arr
		}
	}
	if st := resolveStatus(rec, true, v, connected); rec.Status != st {
		diff["status"] = st
	}
	if len(diff) == 0 {
		return nil
	}
	return diff
}

func applyDiff(rec model.Volume, diff store.Fields) model.Volume {
	if v, ok := diff["size_gib"].(int); ok {
		rec.SizeGiB = v
	}
	if v, ok := diff["source_id"].(string); ok {
		rec.SourceID = v
	}
	if v, ok := diff["array_id"].(string); ok {
		rec.ArrayID = v
	}
	if v, ok := diff["status"].(model.Status); ok {
		rec.Status = v
	}
	if v, ok := diff["cloud_rev"].(int64); ok {
		rec.CloudRev = v
	}
	return rec
}

// FIX (return actual modified count from flushOps): Previously sweep() and
// totals() returned len(ops), over-reporting when conditional updates did not
// match (e.g. young volumes protected by OlderThan("created_at", 2m)).
func (d *Discovery) flushOps(ctx context.Context, account string, ops []store.Op, inserts []insertConflict, existingByID map[string]model.Volume) (int, error) {
	insertByIdx := make(map[int]insertConflict, len(inserts))
	for _, ic := range inserts {
		insertByIdx[ic.idx] = ic
	}
	modified := 0
	for start := 0; start < len(ops); start += store.MaxBulkOps {
		end := min(start+store.MaxBulkOps, len(ops))
		batch := ops[start:end]
		batchIdx := make([]int, len(batch))
		for i := range batch {
			batchIdx[i] = start + i
		}
		var conflicts []insertConflict
		for attempt := 0; len(batch) > 0; attempt++ {
			var results []store.Result
			if err := retryStore(ctx, account+":bulk", func() error {
				var berr error
				results, berr = d.volumes.Bulk(ctx, batch)
				return berr
			}); err != nil {
				return modified, err
			}
			var retryBatch []store.Op
			var retryIdx []int
			for i, r := range results {
				if r.Err == nil {
					if r.Modified {
						modified++
					}
					continue
				}
				if errors.Is(r.Err, store.ErrConditionFailed) {
					if ic, ok := insertByIdx[batchIdx[i]]; ok {
						conflicts = append(conflicts, ic)
						continue
					}
				}
				if errors.Is(r.Err, store.ErrUnavailable) || errors.Is(r.Err, store.ErrTimeout) {
					retryBatch = append(retryBatch, batch[i])
					retryIdx = append(retryIdx, batchIdx[i])
					continue
				}
				return modified, r.Err
			}
			if len(retryBatch) == 0 {
				break
			}
			if attempt >= 5 {
				return modified, store.ErrUnavailable
			}
			if err := rt.Sleep(ctx, jitterWait(account+":bulk-item", attempt, 100*time.Millisecond, 2*time.Second)); err != nil {
				return modified, err
			}
			batch, batchIdx = retryBatch, retryIdx
		}
		var updates []store.Op
		for _, ic := range conflicts {
			var rec model.Volume
			var found bool
			if err := retryStore(ctx, account+":conflict-get", func() error {
				var gerr error
				rec, found, gerr = d.volumes.Get(ctx, account, ic.vol.ID, discoveryFields()...)
				return gerr
			}); err != nil {
				return modified, err
			}
			if found {
				if diff := diffVolume(rec, ic.vol, ic.instType, ic.connected); diff != nil {
					// Eq("status", rec.Status) + cloudRevCond guards against
					// concurrent transitions and stale discovery overwrites
					// while allowing a wrongly deleted non-member to recover.
					diff["cloud_rev"] = rec.CloudRev + 1
					updates = append(updates, store.UpdateOp(account, ic.vol.ID, store.Update{
						Set: diff,
						If:  []store.Cond{store.Eq("status", rec.Status), cloudRevCond(rec.CloudRev)},
					}))
					if existingByID != nil {
						existingByID[ic.vol.ID] = applyDiff(rec, diff)
					}
				} else if existingByID != nil {
					existingByID[ic.vol.ID] = rec
				}
			}
		}
		if len(updates) > 0 {
			n, err := d.flushOps(ctx, account, updates, nil, nil)
			modified += n
			if err != nil {
				return modified, err
			}
		}
	}
	return modified, nil
}

// sweep marks deleted the records, in cleanly-scanned regions, that this run
// did not see: their volumes are gone from the cloud.
//
// FIX (eliminate redundant store scan + safe conditional bulk sweep):
// Previously sweep() re-scanned the entire account's volumes from the store
// and issued an unconditional full-document Put per deleted volume. Reusing the
// already-prefetched existingList removes the extra full-account scan; checking
// !seenIDs[rec.ID] with store.OlderThan("created_at", 2m) protects newly
// created records under cloud.lag and is immune to clock.skew; and batching
// status-guarded UpdateOps via flushOps avoids clobbering concurrent writes.
func (d *Discovery) sweep(ctx context.Context, account string, scanned []string, existing []model.Volume, byID map[string]model.Volume, seenIDs map[string]bool) (int, error) {
	inScan := map[string]bool{}
	for _, r := range scanned {
		inScan[r] = true
	}
	var ops []store.Op
	var sweptIDs []string
	for _, rec := range existing {
		if !inScan[rec.Region] || seenIDs[rec.ID] {
			continue
		}
		switch rec.Status {
		case model.StatusDeleted, model.StatusMigrating, model.StatusManaged:
			continue // a managed volume's cloud volume is gone by design
		}
		sweptIDs = append(sweptIDs, rec.ID)
		// FIX (guard sweep with cloud_rev and OlderThan("updated_at", 2m)):
		// In addition to OlderThan("created_at", 2m) and clean-region tracking,
		// guarding on cloudRevCond(rec.CloudRev) and OlderThan("updated_at", 2m)
		// prevents a stale sweep from deleting a volume recently updated or seen
		// by another discovery run, without bumping updated_at on unchanged docs.
		ops = append(ops, store.UpdateOp(account, rec.ID, store.Update{
			Set: store.Fields{"status": model.StatusDeleted, "cloud_rev": rec.CloudRev + 1},
			If: []store.Cond{
				store.Eq("status", rec.Status),
				store.NotIn("status", model.StatusDeleted, model.StatusMigrating, model.StatusManaged),
				cloudRevCond(rec.CloudRev),
				store.OlderThan("created_at", 2*time.Minute),
				store.OlderThan("updated_at", 2*time.Minute),
			},
		}))
	}
	modified, err := d.flushOps(ctx, account, ops, nil, nil)
	if err != nil {
		return modified, err
	}
	// FIX (exclude swept members from same-run totals): Previously sweep() did
	// not update the in-memory byID map, so totals() still saw swept members as
	// StatusMember in the same run.
	for _, id := range sweptIDs {
		cur := byID[id]
		cur.Status = model.StatusDeleted
		byID[id] = cur
	}
	return modified, nil
}

// totals brings each managed volume's SizeGiB in step with its current array.
//
// FIX (in-memory totals + ArrayID filtering + SizeGiB-only conditional Update):
// Previously totals() queried every managed volume and then ran a separate
// Limit:100 Find per managed volume, summed across all members (ignoring
// ArrayID and completeness), and overwrote SizeGiB/IOPS/Throughput via Put.
// That caused N+1 store reads, truncated >100 historical members, inflated
// IOPS/throughput from gp3 minimums (3000 IOPS / 125 MB/s per member), and
// clobbered collector fields. We compute SizeGiB in memory from prefetched
// members matching vol.ArrayID and batch conditional Updates via flushOps.
func (d *Discovery) totals(ctx context.Context, account, source string, existing []model.Volume, byID map[string]model.Volume, newMembers []model.Volume) (int, error) {
	membersBySource := map[string][]model.Volume{}
	for _, rec := range existing {
		cur := byID[rec.ID]
		if cur.Status == model.StatusMember && cur.SourceID != "" {
			membersBySource[cur.SourceID] = append(membersBySource[cur.SourceID], cur)
		}
	}
	for _, m := range newMembers {
		cur := byID[m.ID]
		if cur.Status == model.StatusMember && cur.SourceID != "" {
			membersBySource[cur.SourceID] = append(membersBySource[cur.SourceID], cur)
		}
	}

	var managed []model.Volume
	if source != "" {
		var vol model.Volume
		var found bool
		if err := retryStore(ctx, account+":get-source", func() error {
			var gerr error
			vol, found, gerr = d.volumes.Get(ctx, account, source, discoveryFields()...)
			return gerr
		}); err != nil {
			return 0, err
		}
		if found && vol.Status == model.StatusManaged {
			managed = []model.Volume{vol}
		}
	} else {
		for _, rec := range existing {
			if cur := byID[rec.ID]; cur.Status == model.StatusManaged {
				managed = append(managed, cur)
			}
		}
	}

	var ops []store.Op
	for _, vol := range managed {
		size, ok := arraySizeUpdate(vol, membersBySource[vol.ID])
		if !ok {
			continue
		}
		ops = append(ops, store.UpdateOp(account, vol.ID, store.Update{
			Set: store.Fields{"size_gib": size},
			If:  []store.Cond{store.Eq("status", model.StatusManaged), store.Eq("array_id", vol.ArrayID)},
		}))
	}
	return d.flushOps(ctx, account, ops, nil, nil)
}

// arraySizeUpdate returns the updated array SizeGiB when all expected members
// of vol.ArrayID are present with SizeGiB > 0 and their sum differs from
// vol.SizeGiB.
func arraySizeUpdate(vol model.Volume, members []model.Volume) (int, bool) {
	if vol.Status != model.StatusManaged || vol.ArrayID == "" || vol.Members <= 0 {
		return 0, false
	}
	size, matched := 0, 0
	for _, m := range members {
		if m.Status != model.StatusMember || m.ArrayID != vol.ArrayID || m.SizeGiB <= 0 {
			continue
		}
		size += m.SizeGiB
		matched++
	}
	if matched != vol.Members || size == vol.SizeGiB {
		return 0, false
	}
	return size, true
}

// FIX (deterministic jittered backoff): Previously retry() and retryStore()
// slept for unjittered powers of two, which can synchronize retries across
// parallel region goroutines. Hashing (key, attempt) with hash/fnv spreads
// sleeps across [wait/2, wait] while staying deterministic for the same seed.
func jitterWait(key string, attempt int, base, maxWait time.Duration) time.Duration {
	wait := min(base<<min(attempt, 10), maxWait)
	half := wait / 2
	if half <= 0 {
		return wait
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(key))
	var buf [24]byte
	_, _ = h.Write(strconv.AppendInt(buf[:0], int64(attempt), 10))
	return half + time.Duration(h.Sum64()%uint64(half+1))
}

// retryStore retries transient store errors on idempotent reads/conditional writes.
func retryStore(ctx context.Context, key string, fn func() error) error {
	var err error
	for attempt := 0; attempt < 6; attempt++ {
		err = fn()
		if !errors.Is(err, store.ErrUnavailable) && !errors.Is(err, store.ErrTimeout) {
			return err
		}
		if serr := rt.Sleep(ctx, jitterWait(key, attempt, 100*time.Millisecond, 2*time.Second)); serr != nil {
			return serr
		}
	}
	return err
}

// retry retries throttled and failed cloud calls a few times.
func retry(ctx context.Context, key string, fn func() error) error {
	var err error
	for attempt := 0; attempt < 8; attempt++ {
		err = fn()
		if !errors.Is(err, cloud.ErrThrottled) && !errors.Is(err, cloud.ErrUnavailable) {
			return err
		}
		if serr := rt.Sleep(ctx, jitterWait(key, attempt, 250*time.Millisecond, 8*time.Second)); serr != nil {
			return serr
		}
	}
	return err
}
