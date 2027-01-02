// Package dispatcher starts actions on volumes.
//
// It takes action requests from the actions queue, checks that the volume
// can take the action (optimize: a monitored volume; resize: a managed
// one), marks it migrating, and posts the command to the agent on the
// volume's instance. The agent works asynchronously and
// reports on the agent-reports queue, which the status writer records.
package dispatcher

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"inventory/infra/agentapi"
	"inventory/infra/queue"
	"inventory/infra/rt"
	"inventory/infra/store"
	"inventory/model"
)

// Dispatcher is one replica.
type Dispatcher struct {
	volumes     *store.Collection[model.Volume]
	connections *store.Collection[model.Connection]
}

// New returns a replica.
func New() rt.Runner {
	return &Dispatcher{
		volumes:     store.Open[model.Volume](model.Volumes),
		connections: store.Open[model.Connection](model.Connections),
	}
}

// Run takes action requests until the simulation ends.
func (d *Dispatcher) Run(ctx context.Context) error {
	for {
		msgs, err := queue.Receive(ctx, model.Actions, 10, 20*time.Second)
		if err != nil {
			rt.Log(ctx).Warn("receive failed", "err", err)
			_ = rt.Sleep(ctx, time.Second)
			continue
		}
		if len(msgs) == 0 {
			continue
		}
		var receipts []string
		failed := false
		for _, m := range msgs {
			var req model.ActionRequest
			if err := json.Unmarshal(m.Body, &req); err != nil {
				rt.Log(ctx).Error("bad request", "err", err)
				receipts = append(receipts, m.Receipt)
				continue
			}
			if err := d.handle(ctx, req); err != nil {
				rt.Log(ctx).Error("dispatch failed", "action", req.ActionID, "volume", req.VolumeID, "err", err)
				failed = true
				continue
			}
			receipts = append(receipts, m.Receipt)
		}
		if failed {
			continue // the batch comes back after the visibility timeout
		}
		if err := queue.DeleteBatch(ctx, model.Actions, receipts); err != nil {
			rt.Log(ctx).Warn("delete failed", "err", err)
		}
	}
}

func (d *Dispatcher) handle(ctx context.Context, req model.ActionRequest) error {
	log := rt.Log(ctx).With("action", req.ActionID, "volume", req.VolumeID)
	vol, found, err := d.volumes.Get(ctx, req.Account, req.VolumeID)
	if err != nil {
		return err
	}
	if !found {
		log.Info("no such volume; dropping")
		return nil
	}
	want := model.StatusMonitored
	if req.Kind == model.KindResize {
		want = model.StatusManaged
	}
	// FIX (handle redelivered action after agentapi.Post ErrTimeout):
	// Previously, after ErrTimeout left the volume migrating, the redelivered
	// request failed `vol.Status != want` and was dropped, stranding the volume
	// in migrating forever if the timed-out command never arrived. On
	// redelivery with the same action_id: if progress > 0 the agent definitely
	// received it (drop); if the agent is disconnected/ErrGone, undo migrating
	// so it isn't stranded; otherwise re-post the command.
	retrySameAction := vol.Status == model.StatusMigrating && vol.ActionID == req.ActionID
	if retrySameAction && vol.Progress > 0 {
		log.Info("action already running on agent; dropping redelivery")
		return nil
	}
	if !retrySameAction && vol.Status != want {
		log.Info("volume cannot take the action; dropping", "kind", req.Kind, "status", vol.Status)
		return nil
	}

	prevStatus, prevAction := want, vol.ArrayID
	if !retrySameAction {
		// FIX (atomic distributed per-instance lease on connections):
		// Previously two dispatcher replicas could both pass instanceBusy()
		// concurrently and dispatch two actions to the same agent. Atomically
		// setting lease_action_id on the instance's Connection record (only
		// when missing or empty) enforces mutual exclusion across replicas.
		leaseRes, err := d.connections.Update(ctx, req.Account, vol.AttachedTo, store.Update{
			Set: store.Fields{"lease_action_id": req.ActionID},
			If:  []store.Cond{store.Missing("lease_action_id")},
		})
		if err != nil {
			return err
		}
		if !leaseRes.Matched {
			// Also allow acquiring if an empty string was stored.
			leaseRes, err = d.connections.Update(ctx, req.Account, vol.AttachedTo, store.Update{
				Set: store.Fields{"lease_action_id": req.ActionID},
				If:  []store.Cond{store.Eq("lease_action_id", "")},
			})
			if err != nil {
				return err
			}
		}
		if !leaseRes.Matched {
			conn, connected, err := d.connections.Get(ctx, req.Account, vol.AttachedTo, "id", "lease_action_id")
			if err != nil {
				return err
			}
			if !connected {
				log.Info("agent not connected; dropping")
				return nil
			}
			if conn.LeaseActionID != req.ActionID {
				req.Attempt++
				body, _ := json.Marshal(req)
				log.Info("instance lease held by another action; retrying later", "holder", conn.LeaseActionID, "attempt", req.Attempt)
				return queue.Send(ctx, model.Actions, queue.Entry{Body: body, Delay: time.Minute})
			}
		}

		// Secondary safety check in case an instance reconnected while migrating.
		busy, err := d.instanceBusy(ctx, req.Account, vol.AttachedTo)
		if err != nil {
			d.releaseLease(ctx, req.Account, vol.AttachedTo, req.ActionID)
			return err
		}
		if busy {
			d.releaseLease(ctx, req.Account, vol.AttachedTo, req.ActionID)
			req.Attempt++
			body, _ := json.Marshal(req)
			log.Info("instance busy; retrying later", "attempt", req.Attempt)
			return queue.Send(ctx, model.Actions, queue.Entry{Body: body, Delay: time.Minute})
		}

		// FIX (field-level conditional Update instead of full-document Put):
		// Previously Put replaced the whole document (wiping concurrent utilization
		// collector fields) and was unguarded (allowing duplicate dispatches on the
		// same volume). Guarding with Eq("status", want) makes claiming the volume
		// atomic and leaves unrelated fields untouched.
		res, err := d.volumes.Update(ctx, req.Account, req.VolumeID, store.Update{
			Set: store.Fields{
				"status":    model.StatusMigrating,
				"progress":  0,
				"action_id": req.ActionID,
				"action_at": rt.Now(ctx),
			},
			If: []store.Cond{store.Eq("status", want)},
		})
		if err != nil {
			d.releaseLease(ctx, req.Account, vol.AttachedTo, req.ActionID)
			return err
		}
		if !res.Matched {
			d.releaseLease(ctx, req.Account, vol.AttachedTo, req.ActionID)
			log.Info("volume status changed concurrently; dropping")
			return nil
		}
	} else {
		if _, connected, err := d.connections.Get(ctx, req.Account, vol.AttachedTo, "id"); err != nil {
			return err
		} else if !connected {
			if _, uerr := d.volumes.Update(ctx, req.Account, req.VolumeID, store.Update{
				Set: store.Fields{"status": want, "action_id": vol.ArrayID},
				If:  []store.Cond{store.Eq("status", model.StatusMigrating), store.Eq("action_id", req.ActionID)},
			}); uerr != nil {
				return uerr
			}
			log.Info("agent not connected; dropping")
			return nil
		}
	}

	body, _ := json.Marshal(model.Command{ActionID: req.ActionID, Kind: req.Kind, VolumeID: req.VolumeID,
		SizeGiB: req.SizeGiB, IOPS: req.IOPS, Throughput: req.Throughput})
	err = agentapi.Post(ctx, req.Account, vol.AttachedTo, body)
	if err == nil {
		log.Info("dispatched")
		return nil
	}
	// FIX (only undo migrating on ErrGone, not ErrTimeout): Per agentapi,
	// ErrGone guarantees the command was not delivered, whereas ErrTimeout
	// means it may have been delivered. On ErrTimeout we leave migrating set
	// and return err so redelivery can re-post if needed.
	if errors.Is(err, agentapi.ErrGone) {
		if _, uerr := d.volumes.Update(ctx, req.Account, req.VolumeID, store.Update{
			Set: store.Fields{"status": prevStatus, "action_id": prevAction},
			If:  []store.Cond{store.Eq("status", model.StatusMigrating), store.Eq("action_id", req.ActionID)},
		}); uerr != nil {
			return uerr
		}
		d.releaseLease(ctx, req.Account, vol.AttachedTo, req.ActionID)
		log.Info("agent gone; dropping")
		return nil
	}
	return err
}

func (d *Dispatcher) releaseLease(ctx context.Context, account, instance, actionID string) {
	_, _ = d.connections.Update(ctx, account, instance, store.Update{
		Unset: []string{"lease_action_id"},
		If:    []store.Cond{store.Eq("lease_action_id", actionID)},
	})
}

// instanceBusy reports whether another volume on the instance is migrating.
func (d *Dispatcher) instanceBusy(ctx context.Context, account, instance string) (bool, error) {
	// FIX (filter by (account, attached_to) index with Limit: 1 and projection):
	// Previously instanceBusy() scanned every migrating volume in the account
	// (23k+ docs examined, ~9 MB returned). Filtering by attached_to uses the
	// (account, attached_to) index, examining only the instance's own volumes,
	// and Limit: 1 + Fields: ["id"] stops at the first match.
	vols, _, err := d.volumes.Find(ctx, store.Query{
		Where:  []store.Cond{store.Eq("account", account), store.Eq("attached_to", instance), store.Eq("status", model.StatusMigrating)},
		Fields: []string{"id"},
		Limit:  1,
	})
	if err != nil {
		return false, err
	}
	return len(vols) > 0, nil
}
