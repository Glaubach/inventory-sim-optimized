package discovery

import (
	"inventory/infra/cloud"
	"inventory/infra/store"
	"inventory/model"
)

// resolveStatus decides a volume's status from the cloud volume, the existing
// store record (if found), and whether its attached instance has an open agent
// connection.
func resolveStatus(rec model.Volume, found bool, v cloud.Volume, connected bool) model.Status {
	if v.Tags[cloud.TagSource] != "" {
		// FIX (prevent resurrecting retired members): Previously discovery
		// unconditionally returned StatusMember for any volume tagged with
		// TagSource. When statuswriter retired an old array's members to
		// StatusDeleted while they were still visible in the cloud (before the
		// agent deleted them or under cloud.lag), discovery flipped them back
		// from deleted -> member (1,349 times in baseline), polluting totals().
		if found && rec.Status == model.StatusDeleted {
			return model.StatusDeleted
		}
		return model.StatusMember
	}
	if found {
		switch rec.Status {
		case model.StatusMigrating, model.StatusManaged:
			return rec.Status // owned by the action flow: not ours to change
		case model.StatusDeleted:
			// FIX (prevent resurrecting swept volumes under cloud.lag): Once a
			// volume has been safely marked deleted, a lagged cloud listing must
			// not resurrect it back to a live status.
			return model.StatusDeleted
		}
	}
	if v.AttachedTo == "" {
		return model.StatusDetached
	}
	if connected {
		return model.StatusMonitored
	}
	return model.StatusUnmonitored
}

// buildNewVolume constructs a new Volume record from a cloud volume.
func buildNewVolume(account string, v cloud.Volume, instType string, connected bool) model.Volume {
	rec := model.Volume{
		Account:      account,
		ID:           v.ID,
		Region:       v.Region,
		SizeGiB:      v.SizeGiB,
		Type:         v.Type,
		IOPS:         v.IOPS,
		Throughput:   v.Throughput,
		AttachedTo:   v.AttachedTo,
		InstanceType: instType,
		Status:       resolveStatus(model.Volume{}, false, v, connected),
	}
	if v.AttachedTo == "" {
		rec.InstanceType = ""
	}
	if src := v.Tags[cloud.TagSource]; src != "" {
		rec.SourceID = src
		rec.ArrayID = v.Tags[cloud.TagArray]
	}
	return rec
}

// computeVolumeDiff returns only the fields that changed between the stored
// record rec and the cloud volume v. Returning nil means no write is needed.
func computeVolumeDiff(rec model.Volume, v cloud.Volume, instType string, connected bool) store.Fields {
	// FIX (protect managed & deleted records from stale cloud listings):
	// Previously record() overwrote SizeGiB/IOPS/Throughput on every volume via
	// full-document Put. If a volume had just become StatusManaged and its old
	// cloud volume still appeared under cloud.lag, discovery overwrote the new
	// array's totals with the old cloud volume's attributes. Likewise, a
	// StatusDeleted record (such as a retired member) must never be modified or
	// resurrected.
	if rec.Status == model.StatusManaged || rec.Status == model.StatusDeleted {
		return nil
	}

	// FIX (preserve InstanceType under cloud.lag): If DescribeInstances briefly
	// misses a newly launched instance due to eventual consistency, keep the
	// already-known InstanceType while AttachedTo is unchanged; only clear it
	// when detached or moved to a different instance.
	desiredInstType := ""
	if v.AttachedTo != "" {
		if instType != "" {
			desiredInstType = instType
		} else if rec.AttachedTo == v.AttachedTo {
			desiredInstType = rec.InstanceType
		}
	}

	desiredStatus := resolveStatus(rec, true, v, connected)
	isMember := v.Tags[cloud.TagSource] != ""

	diff := store.Fields{}
	if rec.Region != v.Region {
		diff["region"] = v.Region
	}
	// If a managed volume is currently migrating a resize (ArrayID != "") and
	// its original non-member cloud volume lingers under cloud.lag, do not
	// overwrite array size/performance fields.
	if isMember || rec.ArrayID == "" {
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
	if rec.InstanceType != desiredInstType {
		diff["instance_type"] = desiredInstType
	}
	if src := v.Tags[cloud.TagSource]; src != "" {
		if rec.SourceID != src {
			diff["source_id"] = src
		}
		if arr := v.Tags[cloud.TagArray]; rec.ArrayID != arr {
			diff["array_id"] = arr
		}
	}
	if rec.Status != desiredStatus {
		diff["status"] = desiredStatus
	}

	// FIX (skip unchanged records): Previously discovery called Put on every
	// volume on every 10-minute run even when nothing changed, wasting ~30,000
	// writes/run and bumping updated_at (causing the external billing export to
	// re-bill unchanged volumes).
	if len(diff) == 0 {
		return nil
	}
	return diff
}

// applyDiffInMemory returns a copy of rec with the fields in diff applied,
// used to compute post-diff array totals in memory without re-reading the store.
func applyDiffInMemory(rec model.Volume, diff store.Fields) model.Volume {
	if v, ok := diff["region"].(string); ok {
		rec.Region = v
	}
	if v, ok := diff["size_gib"].(int); ok {
		rec.SizeGiB = v
	}
	if v, ok := diff["type"].(string); ok {
		rec.Type = v
	}
	if v, ok := diff["iops"].(int); ok {
		rec.IOPS = v
	}
	if v, ok := diff["throughput"].(int); ok {
		rec.Throughput = v
	}
	if v, ok := diff["attached_to"].(string); ok {
		rec.AttachedTo = v
	}
	if v, ok := diff["instance_type"].(string); ok {
		rec.InstanceType = v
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
	return rec
}

// computeArrayTotals sums SizeGiB over the managed volume's current array
// members. It returns ok=true only when every expected member of vol.ArrayID is
// present and populated and the summed SizeGiB differs from vol.SizeGiB.
//
// FIX (sync SizeGiB only, not IOPS/Throughput): Previously totals() summed
// m.IOPS and m.Throughput across members and overwrote vol.IOPS/vol.Throughput.
// Because each gp3 member gets at least 3000 IOPS and 125 MB/s regardless of
// what was requested, summing members inflated IOPS/throughput (e.g. 3000->6000,
// 125->250), causing managed volumes to disagree with their array and causing
// optimizer to propagate inflated performance on future resizes. Agents only
// grow member capacity (SizeGiB) in place; IOPS and Throughput stay as recorded
// by statuswriter.
func computeArrayTotals(vol model.Volume, members []model.Volume) (size int, ok bool) {
	if vol.Status != model.StatusManaged || vol.ArrayID == "" || vol.Members <= 0 {
		return 0, false
	}
	matched := 0
	for _, m := range members {
		// FIX (filter totals by current ArrayID & completeness): Previously
		// totals() summed every StatusMember under source_id without checking
		// m.ArrayID == vol.ArrayID or verifying all vol.Members had SizeGiB > 0.
		// When old-array members overlapped with new-array members, totals()
		// doubled size; when new members lagged in cloud, totals() halved it.
		if m.Status != model.StatusMember || m.ArrayID != vol.ArrayID || m.SizeGiB <= 0 {
			continue
		}
		size += m.SizeGiB
		matched++
	}
	if matched != vol.Members {
		return 0, false
	}
	if size == vol.SizeGiB {
		return 0, false
	}
	return size, true
}
