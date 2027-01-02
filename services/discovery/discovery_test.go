package discovery

import (
	"slices"
	"testing"

	"inventory/infra/cloud"
	"inventory/infra/store"
	"inventory/model"
)

func TestResolveStatus(t *testing.T) {
	memberTags := map[string]string{cloud.TagSource: "vol-src", cloud.TagArray: "arr-1"}
	cases := []struct {
		name      string
		rec       model.Volume
		found     bool
		vol       cloud.Volume
		connected bool
		want      model.Status
	}{
		{"retired member stays deleted", model.Volume{Status: model.StatusDeleted}, true, cloud.Volume{Tags: memberTags, AttachedTo: "i-1"}, true, model.StatusDeleted},
		{"new member", model.Volume{}, false, cloud.Volume{Tags: memberTags}, false, model.StatusMember},
		{"deleted normal volume recovers", model.Volume{Status: model.StatusDeleted}, true, cloud.Volume{AttachedTo: "i-1"}, true, model.StatusMonitored},
		{"managed preserved", model.Volume{Status: model.StatusManaged}, true, cloud.Volume{AttachedTo: "i-1"}, true, model.StatusManaged},
		{"migrating preserved", model.Volume{Status: model.StatusMigrating}, true, cloud.Volume{}, false, model.StatusMigrating},
		{"detached", model.Volume{Status: model.StatusMonitored}, true, cloud.Volume{}, false, model.StatusDetached},
		{"monitored", model.Volume{}, false, cloud.Volume{AttachedTo: "i-1"}, true, model.StatusMonitored},
		{"unmonitored", model.Volume{}, false, cloud.Volume{AttachedTo: "i-1"}, false, model.StatusUnmonitored},
	}
	for _, tc := range cases {
		if got := resolveStatus(tc.rec, tc.found, tc.vol, tc.connected); got != tc.want {
			t.Errorf("%s: got %q, want %q", tc.name, got, tc.want)
		}
	}
}

func TestNewVolumeRecord(t *testing.T) {
	detached := newVolumeRecord("acct", cloud.Volume{ID: "vol-1", Region: "us-east-1", SizeGiB: 100, Type: "gp3"}, "m6i.large", true)
	if detached.InstanceType != "" || detached.Status != model.StatusDetached {
		t.Fatalf("detached record: got inst=%q status=%q, want empty/detached", detached.InstanceType, detached.Status)
	}
	member := newVolumeRecord("acct", cloud.Volume{
		ID: "vol-m1", Region: "us-east-1", SizeGiB: 50, Type: "gp3", AttachedTo: "i-1",
		Tags: map[string]string{cloud.TagSource: "vol-src", cloud.TagArray: "arr-2"},
	}, "m6i.large", true)
	if member.SourceID != "vol-src" || member.ArrayID != "arr-2" || member.Status != model.StatusMember || member.InstanceType != "m6i.large" {
		t.Fatalf("member record: got %+v", member)
	}
}

func TestDiffVolume(t *testing.T) {
	baseVol := cloud.Volume{ID: "vol-1", Region: "us-east-1", SizeGiB: 100, Type: "gp3", IOPS: 3000, Throughput: 125, AttachedTo: "i-1"}
	baseRec := model.Volume{
		ID: "vol-1", Region: "us-east-1", SizeGiB: 100, Type: "gp3", IOPS: 3000, Throughput: 125,
		AttachedTo: "i-1", InstanceType: "m6i.large", Status: model.StatusMonitored,
	}

	t.Run("unchanged returns nil", func(t *testing.T) {
		if diff := diffVolume(baseRec, baseVol, "m6i.large", true); diff != nil {
			t.Fatalf("expected nil diff, got %v", diff)
		}
	})

	t.Run("managed and deleted member return nil while deleted normal recovers", func(t *testing.T) {
		changed := baseVol
		changed.SizeGiB = 500
		changed.AttachedTo = ""
		managed := baseRec
		managed.Status = model.StatusManaged
		if diff := diffVolume(managed, changed, "", false); diff != nil {
			t.Errorf("managed: expected nil diff, got %v", diff)
		}
		deletedMember := baseRec
		deletedMember.Status = model.StatusDeleted
		memberVol := changed
		memberVol.Tags = map[string]string{cloud.TagSource: "vol-src", cloud.TagArray: "arr-old"}
		if diff := diffVolume(deletedMember, memberVol, "", false); diff != nil {
			t.Errorf("deleted member: expected nil diff, got %v", diff)
		}
		deletedNormal := baseRec
		deletedNormal.Status = model.StatusDeleted
		if diff := diffVolume(deletedNormal, baseVol, "m6i.large", true); diff == nil || diff["status"] != model.StatusMonitored {
			t.Errorf("deleted normal: expected recovery to monitored, got %v", diff)
		}
	})

	t.Run("preserves instance type under cloud lag", func(t *testing.T) {
		if diff := diffVolume(baseRec, baseVol, "", true); diff != nil {
			t.Fatalf("expected nil diff under instance-type lag, got %v", diff)
		}
	})

	t.Run("detach emits minimal diff", func(t *testing.T) {
		detached := baseVol
		detached.AttachedTo = ""
		diff := diffVolume(baseRec, detached, "m6i.large", false)
		if len(diff) != 3 || diff["attached_to"] != "" || diff["instance_type"] != "" || diff["status"] != model.StatusDetached {
			t.Fatalf("unexpected detach diff: %v", diff)
		}
	})

	t.Run("migrating resize preserves size and perf under lag", func(t *testing.T) {
		rec := baseRec
		rec.Status = model.StatusMigrating
		rec.ArrayID = "arr-new"
		rec.SizeGiB, rec.Type, rec.IOPS, rec.Throughput = 400, "io2", 8000, 500
		if diff := diffVolume(rec, baseVol, "m6i.large", true); diff != nil {
			t.Fatalf("expected nil diff for migrating resize under lag, got %v", diff)
		}
	})

	t.Run("member stub populated without rewriting status", func(t *testing.T) {
		stub := model.Volume{
			ID: "vol-m1", Region: "us-east-1", SourceID: "vol-src", ArrayID: "arr-1",
			AttachedTo: "i-1", InstanceType: "m6i.large", Status: model.StatusMember,
		}
		mv := cloud.Volume{
			ID: "vol-m1", Region: "us-east-1", SizeGiB: 200, Type: "gp3", IOPS: 3000, Throughput: 125,
			AttachedTo: "i-1", Tags: map[string]string{cloud.TagSource: "vol-src", cloud.TagArray: "arr-1"},
		}
		diff := diffVolume(stub, mv, "m6i.large", true)
		if len(diff) != 4 || diff["size_gib"] != 200 || diff["type"] != "gp3" || diff["iops"] != 3000 || diff["throughput"] != 125 {
			t.Fatalf("unexpected member stub diff: %v", diff)
		}
		if _, hasStatus := diff["status"]; hasStatus {
			t.Fatalf("did not expect unchanged status in diff: %v", diff)
		}
	})
}

func TestApplyDiff(t *testing.T) {
	rec := model.Volume{ID: "vol-m1", SizeGiB: 100, SourceID: "old-src", ArrayID: "old-arr", Status: model.StatusDetached}
	got := applyDiff(rec, store.Fields{
		"size_gib":  250,
		"source_id": "vol-src",
		"array_id":  "arr-2",
		"status":    model.StatusMember,
	})
	if got.SizeGiB != 250 || got.SourceID != "vol-src" || got.ArrayID != "arr-2" || got.Status != model.StatusMember {
		t.Fatalf("unexpected applyDiff result: %+v", got)
	}
}

func TestArraySizeUpdate(t *testing.T) {
	vol := model.Volume{ID: "vol-src", Status: model.StatusManaged, ArrayID: "arr-2", Members: 2, SizeGiB: 200, IOPS: 3000, Throughput: 125}

	t.Run("sums active members of current array only", func(t *testing.T) {
		members := []model.Volume{
			{ID: "m1", Status: model.StatusMember, ArrayID: "arr-2", SizeGiB: 150},
			{ID: "m2", Status: model.StatusMember, ArrayID: "arr-2", SizeGiB: 150},
			{ID: "old", Status: model.StatusMember, ArrayID: "arr-1", SizeGiB: 999},
			{ID: "del", Status: model.StatusDeleted, ArrayID: "arr-2", SizeGiB: 999},
		}
		if size, ok := arraySizeUpdate(vol, members); !ok || size != 300 {
			t.Fatalf("got (%d, %v), want (300, true)", size, ok)
		}
	})

	t.Run("rejects incomplete or zero-size stub arrays", func(t *testing.T) {
		missing := []model.Volume{{ID: "m1", Status: model.StatusMember, ArrayID: "arr-2", SizeGiB: 150}}
		if size, ok := arraySizeUpdate(vol, missing); ok {
			t.Errorf("missing member: got (%d, %v), want ok=false", size, ok)
		}
		withStub := []model.Volume{
			{ID: "m1", Status: model.StatusMember, ArrayID: "arr-2", SizeGiB: 150},
			{ID: "m2", Status: model.StatusMember, ArrayID: "arr-2", SizeGiB: 0},
		}
		if size, ok := arraySizeUpdate(vol, withStub); ok {
			t.Errorf("stub member: got (%d, %v), want ok=false", size, ok)
		}
	})

	t.Run("ignores higher gp3 member IOPS and throughput when size matches", func(t *testing.T) {
		members := []model.Volume{
			{ID: "m1", Status: model.StatusMember, ArrayID: "arr-2", SizeGiB: 100, Type: "gp3", IOPS: 3000, Throughput: 125},
			{ID: "m2", Status: model.StatusMember, ArrayID: "arr-2", SizeGiB: 100, Type: "gp3", IOPS: 3000, Throughput: 125},
		}
		if size, ok := arraySizeUpdate(vol, members); ok {
			t.Fatalf("got (%d, %v), want ok=false when size matches", size, ok)
		}
	})
}

func TestDiscoveryFields(t *testing.T) {
	fields := discoveryFields()
	if !slices.Contains(fields, "updated_at") {
		t.Fatalf("expected updated_at in discoveryFields: %v", fields)
	}
	for _, excluded := range []string{"used_gib", "last_utilization_at", "rev"} {
		if slices.Contains(fields, excluded) {
			t.Errorf("unexpected field %q in discoveryFields: %v", excluded, fields)
		}
	}
}
