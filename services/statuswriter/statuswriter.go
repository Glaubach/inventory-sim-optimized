// Package statuswriter records what agents report about the actions they
// run: progress, success, failure.
//
// When an action succeeds, the volume is managed by the action's array:
// it records the array and its totals, retires the members of the array it
// replaced, which the agent deletes, and asks discovery to refresh the
// volume.
package statuswriter

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"inventory/infra/queue"
	"inventory/infra/rt"
	"inventory/infra/store"
	"inventory/model"
)

// StatusWriter is one replica.
type StatusWriter struct {
	volumes     *store.Collection[model.Volume]
	connections *store.Collection[model.Connection]
}

// New returns a replica.
func New() rt.Runner {
	return &StatusWriter{
		volumes:     store.Open[model.Volume](model.Volumes),
		connections: store.Open[model.Connection](model.Connections),
	}
}

// Run takes agent reports until the simulation ends.
func (w *StatusWriter) Run(ctx context.Context) error {
	for {
		msgs, err := queue.Receive(ctx, model.AgentReports, 10, 20*time.Second)
		if err != nil {
			rt.Log(ctx).Warn("receive failed", "err", err)
			_ = rt.Sleep(ctx, time.Second)
			continue
		}
		for _, m := range msgs {
			var rep model.Report
			if err := json.Unmarshal(m.Body, &rep); err != nil {
				rt.Log(ctx).Error("bad report", "err", err)
				_ = queue.Delete(ctx, model.AgentReports, m.Receipt)
				continue
			}
			if err := w.handle(ctx, rep); err != nil {
				rt.Log(ctx).Error("report failed", "volume", rep.VolumeID, "err", err)
				continue
			}
			if err := queue.Delete(ctx, model.AgentReports, m.Receipt); err != nil {
				rt.Log(ctx).Warn("delete failed", "err", err)
			}
		}
	}
}

func (w *StatusWriter) handle(ctx context.Context, rep model.Report) error {
	log := rt.Log(ctx).With("action", rep.ActionID, "volume", rep.VolumeID, "state", rep.State)
	vol, found, err := w.volumes.Get(ctx, rep.Account, rep.VolumeID)
	if err != nil {
		return err
	}
	if !found {
		log.Info("no such volume; dropping")
		return nil
	}
	// FIX (verify report belongs to the volume's current migrating action, while
	// allowing redelivered ReportSucceeded to finish retire/refresh):
	// Previously handle() only compared rep.At (agent clock) against
	// vol.ActionAt (dispatcher clock), which dropped valid reports under
	// clock.skew and never checked rep.ActionID == vol.ActionID. Also, if
	// retire() or queue.Send failed after Update moved vol to StatusManaged, a
	// redelivered ReportSucceeded was dropped because Status was no longer
	// StatusMigrating. Now redelivered ReportSucceeded for vol.ArrayID finishes
	// idempotent retire() + DiscoveryRefresh.
	if rep.State == model.ReportSucceeded && vol.Status == model.StatusManaged && vol.ArrayID == rep.ActionID {
		w.releaseLease(ctx, rep.Account, vol.AttachedTo, rep.ActionID)
		if err := w.retire(ctx, vol); err != nil {
			return err
		}
		body, _ := json.Marshal(model.Refresh{Account: vol.Account, VolumeID: vol.ID, Region: vol.Region, RequestedAt: rt.Now(ctx)})
		return queue.Send(ctx, model.DiscoveryRefresh, queue.Entry{Body: body})
	}
	if vol.Status != model.StatusMigrating || vol.ActionID != rep.ActionID {
		log.Info("report does not match current migrating action; dropping", "status", vol.Status, "current_action", vol.ActionID)
		return nil
	}
	// Record the members as soon as the agent reports them, once.
	// CloudRev starts at 1 so discovery's cloudRevCond (Missing for 0, Eq for >=1)
	// matches both pre-existing docs (missing) and newly inserted stubs (1).
	for _, id := range rep.Members {
		member := model.Volume{Account: rep.Account, ID: id, Region: vol.Region, AttachedTo: vol.AttachedTo,
			InstanceType: vol.InstanceType, Status: model.StatusMember, SourceID: vol.ID, ArrayID: rep.ActionID, CloudRev: 1}
		if _, err := w.volumes.Put(ctx, member, store.Missing("rev")); err != nil && !errors.Is(err, store.ErrConditionFailed) {
			return err
		}
	}
	set := store.Fields{}
	switch rep.State {
	case model.ReportRunning:
		set["status"] = model.StatusMigrating
		set["progress"] = rep.Progress
	case model.ReportSucceeded:
		vol.ArrayID = rep.ActionID
		set["status"] = model.StatusManaged
		set["progress"] = 100
		set["array_id"] = rep.ActionID
		set["members"] = len(rep.Members)
		set["size_gib"] = rep.SizeGiB
		set["iops"] = rep.IOPS
		set["throughput"] = rep.Throughput
	case model.ReportFailed, model.ReportRejected, model.ReportPending:
		// The volume goes back to what it was; the optimizer asks again.
		log.Info("action did not run", "reason", rep.Reason)
		set["progress"] = 0
		if vol.ArrayID != "" {
			set["status"] = model.StatusManaged
			set["action_id"] = vol.ArrayID
		} else {
			set["status"] = model.StatusMonitored
			set["action_id"] = ""
		}
	default:
		log.Warn("unknown report state; dropping")
		return nil
	}
	// FIX (field-level conditional Update guarded by status + rep.ActionID):
	// Previously Put replaced the whole document (wiping collector fields) and
	// retire() ran before the write was confirmed. Guarding with both
	// Eq("status", StatusMigrating) and Eq("action_id", rep.ActionID) ensures
	// only the active action's transition applies, and retire()/refresh only
	// run after the conditional Update matches.
	res, err := w.volumes.Update(ctx, rep.Account, rep.VolumeID, store.Update{
		Set: set,
		If: []store.Cond{
			store.Eq("status", model.StatusMigrating),
			store.Eq("action_id", rep.ActionID),
		},
	})
	if err != nil {
		return err
	}
	if !res.Matched {
		return nil
	}
	if rep.State != model.ReportRunning {
		w.releaseLease(ctx, rep.Account, vol.AttachedTo, rep.ActionID)
	}
	if rep.State != model.ReportSucceeded {
		return nil
	}
	if err := w.retire(ctx, vol); err != nil {
		return err
	}
	body, _ := json.Marshal(model.Refresh{Account: vol.Account, VolumeID: vol.ID, Region: vol.Region, RequestedAt: rt.Now(ctx)})
	return queue.Send(ctx, model.DiscoveryRefresh, queue.Entry{Body: body})
}

func (w *StatusWriter) releaseLease(ctx context.Context, account, instance, actionID string) {
	if instance == "" {
		return
	}
	_, _ = w.connections.Update(ctx, account, instance, store.Update{
		Unset: []string{"lease_action_id"},
		If:    []store.Cond{store.Eq("lease_action_id", actionID)},
	})
}

// retire marks deleted the members of the arrays vol's new array replaced.
func (w *StatusWriter) retire(ctx context.Context, vol model.Volume) error {
	// FIX (atomic field-level UpdateMany instead of Find + per-member Put):
	// Previously retire() replaced each old member via whole-document Put
	// (clobbering concurrent fields) and missed >1000 historical members.
	_, err := w.volumes.UpdateMany(ctx, []store.Cond{
		store.Eq("account", vol.Account),
		store.Eq("source_id", vol.ID),
		store.Eq("status", model.StatusMember),
		store.Ne("array_id", vol.ArrayID),
	}, store.Fields{"status": model.StatusDeleted})
	return err
}
