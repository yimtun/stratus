// Package tencentcloud implements cloud.Cloud against Tencent Cloud Block
// Storage (CBS). Patterns (idempotency, state polling, already-attached
// handling) follow TencentCloud/kubernetes-csi-tencentcloud (Apache-2.0).
//
// Credentials come from TENCENTCLOUD_SECRET_ID / TENCENTCLOUD_SECRET_KEY. The
// region is derived from the disk's zone, so one implementation serves every
// region; a CBS client is built and cached per region on demand.
package tencentcloud

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	cbs "github.com/tencentcloud/tencentcloud-sdk-go/tencentcloud/cbs/v20170312"
	"github.com/tencentcloud/tencentcloud-sdk-go/tencentcloud/common"
	"github.com/tencentcloud/tencentcloud-sdk-go/tencentcloud/common/profile"

	"github.com/stratus/csi-driver/pkg/cloud"
)

const (
	defaultDiskType = "CLOUD_PREMIUM"
	diskChargeType  = "POSTPAID_BY_HOUR"

	stateUnattached = "UNATTACHED"
	stateAttached   = "ATTACHED"

	pollInterval = 5 * time.Second
	pollTimeout  = 2 * time.Minute
)

type tencent struct {
	cred *common.Credential

	mu      sync.Mutex
	clients map[string]*cbs.Client // keyed by region
}

func init() {
	cloud.Register(cloud.TencentCloud, newTencent)
}

func newTencent() (cloud.Cloud, error) {
	id := os.Getenv("TENCENTCLOUD_SECRET_ID")
	key := os.Getenv("TENCENTCLOUD_SECRET_KEY")
	if id == "" || key == "" {
		return nil, fmt.Errorf("missing TENCENTCLOUD_SECRET_ID / TENCENTCLOUD_SECRET_KEY")
	}
	return &tencent{
		cred:    common.NewCredential(id, key),
		clients: map[string]*cbs.Client{},
	}, nil
}

func (t *tencent) Provider() cloud.Provider { return cloud.TencentCloud }

// regionFromZone maps a CBS zone to its region, e.g. ap-guangzhou-3 ->
// ap-guangzhou. Tencent zones are always "<region>-<index>".
func regionFromZone(zone string) string {
	if i := strings.LastIndex(zone, "-"); i > 0 {
		return zone[:i]
	}
	return zone
}

func (t *tencent) clientForZone(zone string) (*cbs.Client, error) {
	region := regionFromZone(zone)
	if region == "" {
		return nil, fmt.Errorf("cannot derive region from zone %q", zone)
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if c, ok := t.clients[region]; ok {
		return c, nil
	}
	c, err := cbs.NewClient(t.cred, region, profile.NewClientProfile())
	if err != nil {
		return nil, fmt.Errorf("create CBS client for region %s: %w", region, err)
	}
	t.clients[region] = c
	return c, nil
}

func (t *tencent) CreateDisk(ctx context.Context, req *cloud.CreateDiskRequest) (*cloud.Disk, error) {
	if req.Zone == "" {
		return nil, fmt.Errorf("tencentcloud: zone is required to create a disk")
	}

	// Idempotency: return the existing disk if one was already created for this
	// CSI name in this zone.
	if existing, err := t.GetDiskByName(ctx, req.Zone, req.Name); err != nil {
		return nil, err
	} else if existing != nil {
		return existing, nil
	}

	client, err := t.clientForZone(req.Zone)
	if err != nil {
		return nil, err
	}

	diskType := req.DiskType
	if diskType == "" {
		diskType = defaultDiskType
	}

	in := cbs.NewCreateDisksRequest()
	in.DiskType = common.StringPtr(diskType)
	in.DiskChargeType = common.StringPtr(diskChargeType)
	in.Placement = &cbs.Placement{Zone: common.StringPtr(req.Zone)}
	in.DiskName = common.StringPtr(req.Name)
	in.DiskCount = common.Uint64Ptr(1)
	in.DiskSize = common.Uint64Ptr(uint64(req.SizeGiB))
	in.Tags = []*cbs.Tag{{
		Key:   common.StringPtr(cloud.CSINameTagKey),
		Value: common.StringPtr(req.Name),
	}}
	if req.SnapshotID != "" {
		in.SnapshotId = common.StringPtr(req.SnapshotID)
	}

	out, err := client.CreateDisksWithContext(ctx, in)
	if err != nil {
		return nil, fmt.Errorf("CreateDisks: %w", err)
	}
	if out.Response == nil || len(out.Response.DiskIdSet) == 0 {
		return nil, fmt.Errorf("CreateDisks returned no disk id")
	}
	diskID := *out.Response.DiskIdSet[0]

	// Wait until the disk leaves CREATING (becomes UNATTACHED/ATTACHED).
	if err := t.waitDiskState(ctx, client, diskID, func(d *cbs.Disk) bool {
		return state(d) == stateUnattached || state(d) == stateAttached
	}); err != nil {
		return nil, err
	}
	return &cloud.Disk{ID: diskID, SizeGiB: req.SizeGiB, Zone: req.Zone}, nil
}

func (t *tencent) GetDiskByName(ctx context.Context, zone, name string) (*cloud.Disk, error) {
	client, err := t.clientForZone(zone)
	if err != nil {
		return nil, err
	}
	in := cbs.NewDescribeDisksRequest()
	in.Filters = []*cbs.Filter{{
		Name:   common.StringPtr("disk-name"),
		Values: []*string{common.StringPtr(name)},
	}}
	out, err := client.DescribeDisksWithContext(ctx, in)
	if err != nil {
		return nil, fmt.Errorf("DescribeDisks: %w", err)
	}
	if out.Response == nil || len(out.Response.DiskSet) == 0 {
		return nil, nil
	}
	return diskFromCBS(out.Response.DiskSet[0]), nil
}

func (t *tencent) DeleteDisk(ctx context.Context, zone, diskID string) error {
	client, err := t.clientForZone(zone)
	if err != nil {
		return err
	}
	// Idempotency: if the disk is already gone, succeed.
	d, err := t.describeByID(ctx, client, diskID)
	if err != nil {
		return err
	}
	if d == nil {
		return nil
	}
	in := cbs.NewTerminateDisksRequest()
	in.DiskIds = []*string{common.StringPtr(diskID)}
	if _, err := client.TerminateDisksWithContext(ctx, in); err != nil {
		return fmt.Errorf("TerminateDisks %s: %w", diskID, err)
	}
	return nil
}

func (t *tencent) AttachDisk(ctx context.Context, zone, diskID, instanceID string) (string, error) {
	client, err := t.clientForZone(zone)
	if err != nil {
		return "", err
	}

	d, err := t.describeByID(ctx, client, diskID)
	if err != nil {
		return "", err
	}
	if d == nil {
		return "", fmt.Errorf("disk %s not found", diskID)
	}
	if state(d) == stateAttached {
		if d.InstanceId != nil && *d.InstanceId == instanceID {
			return "", nil // already attached here (idempotent)
		}
		return "", fmt.Errorf("disk %s is already attached to another instance %v", diskID, deref(d.InstanceId))
	}

	in := cbs.NewAttachDisksRequest()
	in.DiskIds = []*string{common.StringPtr(diskID)}
	in.InstanceId = common.StringPtr(instanceID)
	if _, err := client.AttachDisksWithContext(ctx, in); err != nil {
		return "", fmt.Errorf("AttachDisks %s -> %s: %w", diskID, instanceID, err)
	}

	if err := t.waitDiskState(ctx, client, diskID, func(d *cbs.Disk) bool {
		return state(d) == stateAttached
	}); err != nil {
		return "", err
	}
	// CBS does not return a device path; the Node plugin resolves the device by
	// the disk serial (== diskID) under /dev/disk/by-id.
	return "", nil
}

func (t *tencent) DetachDisk(ctx context.Context, zone, diskID, instanceID string) error {
	client, err := t.clientForZone(zone)
	if err != nil {
		return err
	}

	d, err := t.describeByID(ctx, client, diskID)
	if err != nil {
		return err
	}
	// Already gone, already unattached, or attached elsewhere -> treat as detached.
	if d == nil || state(d) == stateUnattached {
		return nil
	}
	if state(d) == stateAttached && d.InstanceId != nil && *d.InstanceId != instanceID {
		return nil
	}

	in := cbs.NewDetachDisksRequest()
	in.DiskIds = []*string{common.StringPtr(diskID)}
	in.InstanceId = common.StringPtr(instanceID)
	if _, err := client.DetachDisksWithContext(ctx, in); err != nil {
		return fmt.Errorf("DetachDisks %s: %w", diskID, err)
	}

	return t.waitDiskState(ctx, client, diskID, func(d *cbs.Disk) bool {
		return d == nil || state(d) == stateUnattached
	})
}

func (t *tencent) ExpandDisk(ctx context.Context, zone, diskID string, newSizeGiB int64) (int64, error) {
	client, err := t.clientForZone(zone)
	if err != nil {
		return 0, err
	}
	d, err := t.describeByID(ctx, client, diskID)
	if err != nil {
		return 0, err
	}
	if d == nil {
		return 0, fmt.Errorf("disk %s not found", diskID)
	}
	if d.DiskSize != nil && int64(*d.DiskSize) >= newSizeGiB {
		return int64(*d.DiskSize), nil // already large enough (idempotent)
	}
	in := cbs.NewResizeDiskRequest()
	in.DiskId = common.StringPtr(diskID)
	in.DiskSize = common.Uint64Ptr(uint64(newSizeGiB))
	if _, err := client.ResizeDiskWithContext(ctx, in); err != nil {
		return 0, fmt.Errorf("ResizeDisk %s: %w", diskID, err)
	}
	return newSizeGiB, nil
}

func (t *tencent) CreateSnapshot(ctx context.Context, zone, sourceDiskID, name string) (*cloud.Snapshot, error) {
	if existing, err := t.GetSnapshotByName(ctx, zone, name); err != nil {
		return nil, err
	} else if existing != nil {
		return existing, nil
	}
	client, err := t.clientForZone(zone)
	if err != nil {
		return nil, err
	}
	in := cbs.NewCreateSnapshotRequest()
	in.DiskId = common.StringPtr(sourceDiskID)
	in.SnapshotName = common.StringPtr(name)
	out, err := client.CreateSnapshotWithContext(ctx, in)
	if err != nil {
		return nil, fmt.Errorf("CreateSnapshot: %w", err)
	}
	if out.Response == nil || out.Response.SnapshotId == nil {
		return nil, fmt.Errorf("CreateSnapshot returned no snapshot id")
	}
	// Re-read by name to get state/size consistently.
	snap, err := t.GetSnapshotByName(ctx, zone, name)
	if err != nil {
		return nil, err
	}
	if snap == nil {
		return &cloud.Snapshot{ID: *out.Response.SnapshotId, SourceDiskID: sourceDiskID}, nil
	}
	return snap, nil
}

func (t *tencent) DeleteSnapshot(ctx context.Context, zone, snapshotID string) error {
	client, err := t.clientForZone(zone)
	if err != nil {
		return err
	}
	in := cbs.NewDescribeSnapshotsRequest()
	in.SnapshotIds = []*string{common.StringPtr(snapshotID)}
	out, err := client.DescribeSnapshotsWithContext(ctx, in)
	if err != nil {
		return fmt.Errorf("DescribeSnapshots %s: %w", snapshotID, err)
	}
	if out.Response == nil || len(out.Response.SnapshotSet) == 0 {
		return nil // already gone
	}
	del := cbs.NewDeleteSnapshotsRequest()
	del.SnapshotIds = []*string{common.StringPtr(snapshotID)}
	if _, err := client.DeleteSnapshotsWithContext(ctx, del); err != nil {
		return fmt.Errorf("DeleteSnapshots %s: %w", snapshotID, err)
	}
	return nil
}

func (t *tencent) GetSnapshotByName(ctx context.Context, zone, name string) (*cloud.Snapshot, error) {
	client, err := t.clientForZone(zone)
	if err != nil {
		return nil, err
	}
	in := cbs.NewDescribeSnapshotsRequest()
	in.Filters = []*cbs.Filter{{
		Name:   common.StringPtr("snapshot-name"),
		Values: []*string{common.StringPtr(name)},
	}}
	out, err := client.DescribeSnapshotsWithContext(ctx, in)
	if err != nil {
		return nil, fmt.Errorf("DescribeSnapshots: %w", err)
	}
	if out.Response == nil || len(out.Response.SnapshotSet) == 0 {
		return nil, nil
	}
	return snapshotFromCBS(out.Response.SnapshotSet[0]), nil
}

func snapshotFromCBS(s *cbs.Snapshot) *cloud.Snapshot {
	out := &cloud.Snapshot{}
	if s.SnapshotId != nil {
		out.ID = *s.SnapshotId
	}
	if s.DiskId != nil {
		out.SourceDiskID = *s.DiskId
	}
	if s.DiskSize != nil {
		out.SizeGiB = int64(*s.DiskSize)
	}
	if s.SnapshotState != nil {
		out.ReadyToUse = *s.SnapshotState == "NORMAL"
	}
	if s.CreateTime != nil {
		if ts, err := time.Parse("2006-01-02 15:04:05", *s.CreateTime); err == nil {
			out.CreationTime = ts
		}
	}
	return out
}

// describeByID returns the disk, or (nil, nil) if it does not exist.
func (t *tencent) describeByID(ctx context.Context, client *cbs.Client, diskID string) (*cbs.Disk, error) {
	in := cbs.NewDescribeDisksRequest()
	in.DiskIds = []*string{common.StringPtr(diskID)}
	out, err := client.DescribeDisksWithContext(ctx, in)
	if err != nil {
		return nil, fmt.Errorf("DescribeDisks %s: %w", diskID, err)
	}
	if out.Response == nil || len(out.Response.DiskSet) == 0 {
		return nil, nil
	}
	return out.Response.DiskSet[0], nil
}

// waitDiskState polls DescribeDisks until cond is satisfied or the timeout hits.
func (t *tencent) waitDiskState(ctx context.Context, client *cbs.Client, diskID string, cond func(*cbs.Disk) bool) error {
	deadline := time.Now().Add(pollTimeout)
	for {
		d, err := t.describeByID(ctx, client, diskID)
		if err != nil {
			return err
		}
		if cond(d) {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("disk %s did not reach desired state within %s", diskID, pollTimeout)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pollInterval):
		}
	}
}

func state(d *cbs.Disk) string {
	if d == nil || d.DiskState == nil {
		return ""
	}
	return *d.DiskState
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func diskFromCBS(d *cbs.Disk) *cloud.Disk {
	out := &cloud.Disk{}
	if d.DiskId != nil {
		out.ID = *d.DiskId
	}
	if d.DiskSize != nil {
		out.SizeGiB = int64(*d.DiskSize)
	}
	if d.Placement != nil && d.Placement.Zone != nil {
		out.Zone = *d.Placement.Zone
	}
	return out
}
