// Package connections records agents connecting and disconnecting, and
// moves the volumes on their instance between monitored and unmonitored.
package connections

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

// Connections is one replica.
type Connections struct {
	conns   *store.Collection[model.Connection]
	volumes *store.Collection[model.Volume]
}

// New returns a replica.
func New() rt.Runner {
	return &Connections{
		conns:   store.Open[model.Connection](model.Connections),
		volumes: store.Open[model.Volume](model.Volumes),
	}
}

// Run takes connection events until the simulation ends.
func (c *Connections) Run(ctx context.Context) error {
	for {
		msgs, err := queue.Receive(ctx, model.ConnectionEvents, 10, 20*time.Second)
		if err != nil {
			rt.Log(ctx).Warn("receive failed", "err", err)
			_ = rt.Sleep(ctx, time.Second)
			continue
		}
		for _, m := range msgs {
			var ev model.ConnectionEvent
			if err := json.Unmarshal(m.Body, &ev); err != nil {
				rt.Log(ctx).Error("bad event", "err", err)
				_ = queue.Delete(ctx, model.ConnectionEvents, m.Receipt)
				continue
			}
			if err := c.handle(ctx, ev); err != nil {
				rt.Log(ctx).Error("event failed", "instance", ev.Instance, "err", err)
				continue
			}
			if err := queue.Delete(ctx, model.ConnectionEvents, m.Receipt); err != nil {
				rt.Log(ctx).Warn("delete failed", "err", err)
			}
		}
	}
}

func (c *Connections) handle(ctx context.Context, ev model.ConnectionEvent) error {
	switch ev.Kind {
	case "connect":
		// FIX (prevent stale out-of-order connect from overwriting a newer
		// connection, and preserve any active LeaseActionID across reconnects):
		// connection-events is unordered, so insert only if absent
		// (Missing("rev")) or update only connection fields when
		// connected_at < ev.At so an active per-instance lease is not wiped.
		conn := model.Connection{Account: ev.Account, Instance: ev.Instance, ConnectionID: ev.ConnectionID, ConnectedAt: ev.At}
		_, err := c.conns.Put(ctx, conn, store.Missing("rev"))
		if errors.Is(err, store.ErrConditionFailed) {
			res, uerr := c.conns.Update(ctx, ev.Account, ev.Instance, store.Update{
				Set: store.Fields{"connection_id": ev.ConnectionID, "connected_at": ev.At},
				If:  []store.Cond{store.Lte("connected_at", ev.At), store.Ne("connection_id", ev.ConnectionID)},
			})
			if uerr != nil {
				return uerr
			}
			if !res.Matched {
				// Pre-existing connections may have connected_at absent (zero
				// time), where Lte evaluates to false.
				res, uerr = c.conns.Update(ctx, ev.Account, ev.Instance, store.Update{
					Set: store.Fields{"connection_id": ev.ConnectionID, "connected_at": ev.At},
					If:  []store.Cond{store.Missing("connected_at")},
				})
				if uerr != nil {
					return uerr
				}
			}
			if !res.Matched {
				return nil // stale or duplicate connect; newer/same connection already stored
			}
			err = nil
		}
		if err != nil {
			return err
		}
		return c.flip(ctx, ev.Account, ev.Instance, model.StatusUnmonitored, model.StatusMonitored)
	case "disconnect":
		// FIX (guard disconnect Delete by connection_id and skip flip if stale):
		// connection-events is unordered, so an old disconnect must neither
		// delete a newer reconnect's connection record nor flip the instance's
		// volumes back to unmonitored when the agent is already reconnected.
		deleted, err := c.conns.Delete(ctx, ev.Account, ev.Instance, store.Eq("connection_id", ev.ConnectionID))
		if err != nil {
			return err
		}
		if !deleted {
			return nil
		}
		// Agents reconnect within seconds, and events are not ordered: a
		// volume its agent reported on in the last two minutes keeps its
		// status, so a reconnect does not flap it.
		return c.flip(ctx, ev.Account, ev.Instance, model.StatusMonitored, model.StatusUnmonitored, rt.Now(ctx).Add(-2*time.Minute))
	}
	return nil
}

// flip moves the instance's volumes in status from to status to, except
// those reported on after since.
func (c *Connections) flip(ctx context.Context, account, instance string, from, to model.Status, since ...time.Time) error {
	after := ""
	for {
		vols, next, err := c.volumes.Find(ctx, store.Query{
			Where:  []store.Cond{store.Eq("account", account), store.Eq("attached_to", instance)},
			Fields: []string{"id", "status", "last_utilization_at"},
			Limit:  1000,
			After:  after,
		})
		if err != nil {
			return err
		}
		for _, v := range vols {
			if v.Status != from || (len(since) > 0 && v.LastUtilizationAt.After(since[0])) {
				continue
			}
			// FIX (prevent disconnect flip from overriding a newer reconnect):
			// Because conns.Delete and volumes.Update are separate non-transactional
			// ops, a reconnect (conns.Put + flip) can interleave between Delete and
			// Update. Checking conns.Get before Update catches reconnects that
			// arrived before the write; checking conns.Get after Update and
			// restoring monitored catches reconnects whose flip ran before our
			// Update landed, guaranteeing connected => monitored.
			if to == model.StatusUnmonitored {
				if _, connected, err := c.conns.Get(ctx, account, instance, "id"); err != nil {
					return err
				} else if connected {
					return nil
				}
			}
			// FIX (field-level conditional Update with attached_to & atomic
			// last_utilization_at guard): Previously Put replaced the whole
			// document, and Update only checked status—allowing a volume that
			// detached/moved to another instance or received a utilization
			// report between Find and Update to be wrongly flipped. Checking
			// Eq("attached_to", instance) and OlderThan/Missing("last_utilization_at")
			// enforces both invariants atomically on the store's clock.
			conds := []store.Cond{
				store.Eq("status", from),
				store.Eq("attached_to", instance),
			}
			if len(since) > 0 {
				if v.LastUtilizationAt.IsZero() {
					conds = append(conds, store.Missing("last_utilization_at"))
				} else {
					conds = append(conds, store.OlderThan("last_utilization_at", 2*time.Minute))
				}
			}
			res, err := c.volumes.Update(ctx, account, v.ID, store.Update{
				Set: store.Fields{"status": to},
				If:  conds,
			})
			if err != nil {
				return err
			}
			if to == model.StatusUnmonitored && res.Modified {
				if _, connected, err := c.conns.Get(ctx, account, instance, "id"); err != nil {
					return err
				} else if connected {
					if _, err := c.volumes.Update(ctx, account, v.ID, store.Update{
						Set: store.Fields{"status": model.StatusMonitored},
						If:  []store.Cond{store.Eq("status", model.StatusUnmonitored), store.Eq("attached_to", instance)},
					}); err != nil {
						return err
					}
					return nil
				}
			}
		}
		if next == "" {
			return nil
		}
		after = next
	}
}
