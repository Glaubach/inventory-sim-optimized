package discovery

import (
	"testing"

	"inventory/infra/cloud"
	"inventory/model"
)

func TestResolveStatus(t *testing.T) {
	memberTags := map[string]string{cloud.TagSource: "vol-src", cloud.TagArray: "act-1"}

	cases := []struct {
		name      string
		rec       model.Volume
		found     bool
		cv        cloud.Volume
		connected bool
		want      model.Status
	}{
		{
			name:  "new_member",
			found: false,
			cv:    cloud.Volume{ID: "vol-m1", Tags: memberTags},
			want:  model.StatusMember,
		},
		{
			name:  "retired_member_never_resurrected",
			rec:   model.Volume{ID: "vol-m1", Status: model.StatusDeleted},
			found: true,
			cv:    cloud.Volume{ID: "vol-m1", Tags: memberTags},
			want:  model.StatusDeleted,
		},
		{
			name:      "deleted_normal_volume_not_resurrected",
			rec:       model.Volume{ID: "vol-1", Status: model.StatusDeleted},
			found:     true,
			cv:        cloud.Volume{ID: "vol-1", AttachedTo: "i-1"},
			connected: true,
			want:      model.StatusDeleted,
		},
		{
			name:      "managed_status_protected",
			rec:       model.Volume{ID: "vol-1", Status: model.StatusManaged},
			found:     true,
			cv:        cloud.Volume{ID: "vol-1", AttachedTo: ""},
			connected: false,
			want:      model.StatusManaged,
		},
		{
			name:      "migrating_status_protected",
			rec:       model.Volume{ID: "vol-1", Status: model.StatusMigrating},
			found:     true,
			cv:        cloud.Volume{ID: "vol-1", AttachedTo: "i-1"},
			connected: false,
			want:      model.StatusMigrating,
		},
		{
			name:      "detached",
			found:     false,
			cv:        cloud.Volume{ID: "vol-2", AttachedTo: ""},
			connected: true,
			want:      model.StatusDetached,
		},
		{
			name:      "monitored_when_connected",
			found:     false,
			cv:        cloud.Volume{ID: "vol-3", AttachedTo: "i-1"},
			connected: true,
			want:      model.StatusMonitored,
		},
		{
			name:      "unmonitored_when_disconnected",
			found:     false,
			cv:        cloud.Volume{ID: "vol-4", AttachedTo: "i-2"},
			connected: false,
			want:      model.StatusUnmonitored,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := resolveStatus(tc.rec, tc.found, tc.cv, tc.connected)
			if got != tc.want {
				t.Fatalf("resolveStatus() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestComputeVolumeDiff(t *testing.T) {
	baseRec := model.Volume{
		Account:      "acct-alpha",
		ID:           "vol-1",
		Region:       "us-east-1",
		SizeGiB:      100,
		Type:         "gp3",
		IOPS:         3000,
		Throughput:   125,
		AttachedTo:   "i-1",
		InstanceType: "m5.large",
		Status:       model.StatusMonitored,
		Rev:          5,
	}
	baseCloud := cloud.Volume{
		ID:         "vol-1",
		Region:     "us-east-1",
		SizeGiB:    100,
		Type:       "gp3",
		IOPS:       3000,
		Throughput: 125,
		AttachedTo: "i-1",
	}

	t.Run("unchanged_returns_nil", func(t *testing.T) {
		if diff := computeVolumeDiff(baseRec, baseCloud, "m5.large", true); diff != nil {
			t.Fatalf("expected nil diff for unchanged volume, got %v", diff)
		}
	})

	t.Run("managed_skipped_even_when_cloud_differs", func(t *testing.T) {
		rec := baseRec
		rec.Status = model.StatusManaged
		cv := baseCloud
		cv.SizeGiB = 500
		if diff := computeVolumeDiff(rec, cv, "m5.large", true); diff != nil {
			t.Fatalf("expected nil diff for managed volume, got %v", diff)
		}
	})

	t.Run("deleted_member_skipped", func(t *testing.T) {
		rec := baseRec
		rec.Status = model.StatusDeleted
		cv := baseCloud
		cv.Tags = map[string]string{cloud.TagSource: "vol-src", cloud.TagArray: "act-old"}
		if diff := computeVolumeDiff(rec, cv, "m5.large", true); diff != nil {
			t.Fatalf("expected nil diff for deleted member, got %v", diff)
		}
	})

	t.Run("preserves_instance_type_when_missing_under_cloud_lag", func(t *testing.T) {
		if diff := computeVolumeDiff(baseRec, baseCloud, "", true); diff != nil {
			t.Fatalf("expected nil diff when instance type missing for same attachment, got %v", diff)
		}
	})

	t.Run("detach_clears_attachment_and_instance_type", func(t *testing.T) {
		cv := baseCloud
		cv.AttachedTo = ""
		diff := computeVolumeDiff(baseRec, cv, "", false)
		if diff == nil {
			t.Fatal("expected non-nil diff on detach")
		}
		if diff["attached_to"] != "" || diff["instance_type"] != "" || diff["status"] != model.StatusDetached {
			t.Fatalf("unexpected detach diff: %v", diff)
		}
		if len(diff) != 3 {
			t.Fatalf("expected minimal 3-field diff, got %d fields: %v", len(diff), diff)
		}
	})

	t.Run("member_stub_populated", func(t *testing.T) {
		stub := model.Volume{
			Account:      "acct-alpha",
			ID:           "vol-m1",
			Region:       "us-east-1",
			AttachedTo:   "i-1",
			InstanceType: "m5.large",
			SourceID:     "vol-src",
			ArrayID:      "act-2",
			Status:       model.StatusMember,
		}
		cv := cloud.Volume{
			ID:         "vol-m1",
			Region:     "us-east-1",
			SizeGiB:    40,
			Type:       "gp3",
			IOPS:       3000,
			Throughput: 125,
			AttachedTo: "i-1",
			Tags:       map[string]string{cloud.TagSource: "vol-src", cloud.TagArray: "act-2"},
		}
		diff := computeVolumeDiff(stub, cv, "m5.large", true)
		if diff["size_gib"] != 40 || diff["type"] != "gp3" || diff["iops"] != 3000 || diff["throughput"] != 125 {
			t.Fatalf("unexpected stub diff: %v", diff)
		}
		if _, hasStatus := diff["status"]; hasStatus {
			t.Fatalf("status should not be in diff when unchanged: %v", diff)
		}
	})
}

func TestComputeArrayTotals(t *testing.T) {
	vol := model.Volume{
		ID:         "vol-src",
		Status:     model.StatusManaged,
		ArrayID:    "act-2",
		Members:    2,
		SizeGiB:    60,
		IOPS:       6000,
		Throughput: 250,
	}

	t.Run("ignores_old_and_deleted_members_and_detects_agent_growth", func(t *testing.T) {
		members := []model.Volume{
			// Old array still marked member (e.g. race) must be ignored.
			{ID: "vol-old-1", Status: model.StatusMember, ArrayID: "act-1", SizeGiB: 30, IOPS: 3000, Throughput: 125},
			// Retired member must be ignored.
			{ID: "vol-old-2", Status: model.StatusDeleted, ArrayID: "act-2", SizeGiB: 30, IOPS: 3000, Throughput: 125},
			// Current array grown from 30 -> 50 GiB each.
			{ID: "vol-new-1", Status: model.StatusMember, ArrayID: "act-2", SizeGiB: 50, IOPS: 3000, Throughput: 125},
			{ID: "vol-new-2", Status: model.StatusMember, ArrayID: "act-2", SizeGiB: 50, IOPS: 3000, Throughput: 125},
		}
		size, ok := computeArrayTotals(vol, members)
		if !ok || size != 100 {
			t.Fatalf("got (%d, %v), want (100, true)", size, ok)
		}
	})

	t.Run("rejects_incomplete_array_under_cloud_lag", func(t *testing.T) {
		members := []model.Volume{
			{ID: "vol-new-1", Status: model.StatusMember, ArrayID: "act-2", SizeGiB: 50, IOPS: 3000, Throughput: 125},
			// Second member is still an unpopulated statuswriter stub (SizeGiB == 0).
			{ID: "vol-new-2", Status: model.StatusMember, ArrayID: "act-2", SizeGiB: 0, IOPS: 0, Throughput: 0},
		}
		if _, ok := computeArrayTotals(vol, members); ok {
			t.Fatal("expected ok=false when array members are incomplete")
		}
	})

	t.Run("noop_when_already_in_step_even_if_gp3_member_iops_exceed_vol", func(t *testing.T) {
		v := vol
		v.IOPS = 3000
		v.Throughput = 125
		members := []model.Volume{
			{ID: "vol-new-1", Status: model.StatusMember, ArrayID: "act-2", SizeGiB: 30, IOPS: 3000, Throughput: 125},
			{ID: "vol-new-2", Status: model.StatusMember, ArrayID: "act-2", SizeGiB: 30, IOPS: 3000, Throughput: 125},
		}
		if _, ok := computeArrayTotals(v, members); ok {
			t.Fatal("expected ok=false when SizeGiB already matches (must not inflate IOPS/Throughput)")
		}
	})
}
