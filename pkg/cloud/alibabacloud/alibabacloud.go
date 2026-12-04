// Package alibabacloud implements cloud.Cloud against Alibaba Cloud disks (ECS
// block storage). Patterns follow kubernetes-sigs/alibaba-cloud-csi-driver
// (Apache-2.0).
//
// Credentials come from ALIBABA_CLOUD_ACCESS_KEY_ID /
// ALIBABA_CLOUD_ACCESS_KEY_SECRET. The region is derived from the disk's zone;
// an ECS client is built and cached per region on demand.
package alibabacloud

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aliyun/alibaba-cloud-sdk-go/sdk/requests"
	"github.com/aliyun/alibaba-cloud-sdk-go/services/ecs"

	"github.com/stratus/csi-driver/pkg/cloud"
)

const (
	defaultDiskCategory = "cloud_essd"

	statusAvailable = "Available"
	statusInUse     = "In_use"

	pollInterval = 5 * time.Second
	pollTimeout  = 2 * time.Minute
)

type alibaba struct {
	accessKeyID     string
	accessKeySecret string

	mu      sync.Mutex
	clients map[string]*ecs.Client // keyed by region
}

func init() {
	cloud.Register(cloud.AlibabaCloud, newAlibaba)
}

func newAlibaba() (cloud.Cloud, error) {
	id := os.Getenv("ALIBABA_CLOUD_ACCESS_KEY_ID")
	secret := os.Getenv("ALIBABA_CLOUD_ACCESS_KEY_SECRET")
	if id == "" || secret == "" {
		return nil, fmt.Errorf("missing ALIBABA_CLOUD_ACCESS_KEY_ID / ALIBABA_CLOUD_ACCESS_KEY_SECRET")
	}
	return &alibaba{
		accessKeyID:     id,
		accessKeySecret: secret,
		clients:         map[string]*ecs.Client{},
	}, nil
}

func (a *alibaba) Provider() cloud.Provider { return cloud.AlibabaCloud }

// regionFromZone maps a zone to its region. Alibaba zone ids are inconsistent:
// lettered regions append "-<letter>" (cn-hangzhou-i -> cn-hangzhou) while
// numbered regions append "<letter>" directly (ap-southeast-1a ->
// ap-southeast-1). Stripping the trailing letters, then a trailing dash, handles
// both.
func regionFromZone(zone string) string {
	r := strings.TrimRight(zone, "abcdefghijklmnopqrstuvwxyz")
	return strings.TrimRight(r, "-")
}

func (a *alibaba) clientForZone(zone string) (*ecs.Client, error) {
	region := regionFromZone(zone)
	if region == "" {
		return nil, fmt.Errorf("cannot derive region from zone %q", zone)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if c, ok := a.clients[region]; ok {
		return c, nil
	}
	c, err := ecs.NewClientWithAccessKey(region, a.accessKeyID, a.accessKeySecret)
	if err != nil {
		return nil, fmt.Errorf("create ECS client for region %s: %w", region, err)
	}
	a.clients[region] = c
	return c, nil
}

func (a *alibaba) CreateDisk(ctx context.Context, req *cloud.CreateDiskRequest) (*cloud.Disk, error) {
	if req.Zone == "" {
		return nil, fmt.Errorf("alibabacloud: zone is required to create a disk")
	}

	if existing, err := a.GetDiskByName(ctx, req.Zone, req.Name); err != nil {
		return nil, err
	} else if existing != nil {
		return existing, nil
	}

	client, err := a.clientForZone(req.Zone)
	if err != nil {
		return nil, err
	}

	category := req.DiskType
	if category == "" {
		category = defaultDiskCategory
	}

	in := ecs.CreateCreateDiskRequest()
	in.ZoneId = req.Zone
	in.DiskName = req.Name
	in.Size = requests.NewInteger(int(req.SizeGiB))
	in.DiskCategory = category
	in.Tag = &[]ecs.CreateDiskTag{{Key: cloud.CSINameTagKey, Value: req.Name}}
	if req.SnapshotID != "" {
		in.SnapshotId = req.SnapshotID
	}

	out, err := client.CreateDisk(in)
	if err != nil {
		return nil, fmt.Errorf("CreateDisk: %w", err)
	}
	diskID := out.DiskId

	if err := a.waitDiskStatus(ctx, client, req.Zone, diskID, func(d *ecs.Disk) bool {
		return d != nil && (d.Status == statusAvailable || d.Status == statusInUse)
	}); err != nil {
		return nil, err
	}
	return &cloud.Disk{ID: diskID, SizeGiB: req.SizeGiB, Zone: req.Zone}, nil
}

func (a *alibaba) GetDiskByName(ctx context.Context, zone, name string) (*cloud.Disk, error) {
	client, err := a.clientForZone(zone)
	if err != nil {
		return nil, err
	}
	in := ecs.CreateDescribeDisksRequest()
	in.RegionId = regionFromZone(zone)
	in.DiskName = name
	out, err := client.DescribeDisks(in)
	if err != nil {
		return nil, fmt.Errorf("DescribeDisks: %w", err)
	}
	if len(out.Disks.Disk) == 0 {
		return nil, nil
	}
	return diskFromECS(&out.Disks.Disk[0]), nil
}

func (a *alibaba) DeleteDisk(ctx context.Context, zone, diskID string) error {
	client, err := a.clientForZone(zone)
	if err != nil {
		return err
	}
	d, err := a.describeByID(client, zone, diskID)
	if err != nil {
		return err
	}
	if d == nil {
		return nil // already gone
	}
	in := ecs.CreateDeleteDiskRequest()
	in.DiskId = diskID
	if _, err := client.DeleteDisk(in); err != nil {
		return fmt.Errorf("DeleteDisk %s: %w", diskID, err)
	}
	return nil
}

func (a *alibaba) AttachDisk(ctx context.Context, zone, diskID, instanceID string) (string, error) {
	client, err := a.clientForZone(zone)
	if err != nil {
		return "", err
	}
	d, err := a.describeByID(client, zone, diskID)
	if err != nil {
		return "", err
	}
	if d == nil {
		return "", fmt.Errorf("disk %s not found", diskID)
	}
	if d.Status == statusInUse {
		if d.InstanceId == instanceID {
			return "", nil // already attached here
		}
		return "", fmt.Errorf("disk %s is already attached to another instance %s", diskID, d.InstanceId)
	}

	in := ecs.CreateAttachDiskRequest()
	in.InstanceId = instanceID
	in.DiskId = diskID
	if _, err := client.AttachDisk(in); err != nil {
		return "", fmt.Errorf("AttachDisk %s -> %s: %w", diskID, instanceID, err)
	}

	if err := a.waitDiskStatus(ctx, client, zone, diskID, func(d *ecs.Disk) bool {
		return d != nil && d.Status == statusInUse
	}); err != nil {
		return "", err
	}
	// Node resolves the device by serial (== diskID) under /dev/disk/by-id.
	return "", nil
}

func (a *alibaba) DetachDisk(ctx context.Context, zone, diskID, instanceID string) error {
	client, err := a.clientForZone(zone)
	if err != nil {
		return err
	}
	d, err := a.describeByID(client, zone, diskID)
	if err != nil {
		return err
	}
	if d == nil || d.Status == statusAvailable {
		return nil
	}
	if d.Status == statusInUse && d.InstanceId != instanceID {
		return nil
	}

	in := ecs.CreateDetachDiskRequest()
	in.InstanceId = instanceID
	in.DiskId = diskID
	if _, err := client.DetachDisk(in); err != nil {
		return fmt.Errorf("DetachDisk %s: %w", diskID, err)
	}

	return a.waitDiskStatus(ctx, client, zone, diskID, func(d *ecs.Disk) bool {
		return d == nil || d.Status == statusAvailable
	})
}

func (a *alibaba) ExpandDisk(ctx context.Context, zone, diskID string, newSizeGiB int64) (int64, error) {
	client, err := a.clientForZone(zone)
	if err != nil {
		return 0, err
	}
	d, err := a.describeByID(client, zone, diskID)
	if err != nil {
		return 0, err
	}
	if d == nil {
		return 0, fmt.Errorf("disk %s not found", diskID)
	}
	if int64(d.Size) >= newSizeGiB {
		return int64(d.Size), nil // already large enough (idempotent)
	}
	in := ecs.CreateResizeDiskRequest()
	in.DiskId = diskID
	in.NewSize = requests.NewInteger(int(newSizeGiB))
	if _, err := client.ResizeDisk(in); err != nil {
		return 0, fmt.Errorf("ResizeDisk %s: %w", diskID, err)
	}
	return newSizeGiB, nil
}

func (a *alibaba) CreateSnapshot(ctx context.Context, zone, sourceDiskID, name string) (*cloud.Snapshot, error) {
	if existing, err := a.GetSnapshotByName(ctx, zone, name); err != nil {
		return nil, err
	} else if existing != nil {
		return existing, nil
	}
	client, err := a.clientForZone(zone)
	if err != nil {
		return nil, err
	}
	in := ecs.CreateCreateSnapshotRequest()
	in.DiskId = sourceDiskID
	in.SnapshotName = name
	if _, err := client.CreateSnapshot(in); err != nil {
		return nil, fmt.Errorf("CreateSnapshot: %w", err)
	}
	snap, err := a.GetSnapshotByName(ctx, zone, name)
	if err != nil {
		return nil, err
	}
	if snap == nil {
		return nil, fmt.Errorf("snapshot %q not found right after creation", name)
	}
	return snap, nil
}

func (a *alibaba) DeleteSnapshot(ctx context.Context, zone, snapshotID string) error {
	client, err := a.clientForZone(zone)
	if err != nil {
		return err
	}
	in := ecs.CreateDeleteSnapshotRequest()
	in.SnapshotId = snapshotID
	if _, err := client.DeleteSnapshot(in); err != nil {
		// Alibaba returns an error if already gone; treat not-found as success.
		if strings.Contains(err.Error(), "NotFound") {
			return nil
		}
		return fmt.Errorf("DeleteSnapshot %s: %w", snapshotID, err)
	}
	return nil
}

func (a *alibaba) GetSnapshotByName(ctx context.Context, zone, name string) (*cloud.Snapshot, error) {
	client, err := a.clientForZone(zone)
	if err != nil {
		return nil, err
	}
	in := ecs.CreateDescribeSnapshotsRequest()
	in.RegionId = regionFromZone(zone)
	in.SnapshotName = name
	out, err := client.DescribeSnapshots(in)
	if err != nil {
		return nil, fmt.Errorf("DescribeSnapshots: %w", err)
	}
	if len(out.Snapshots.Snapshot) == 0 {
		return nil, nil
	}
	return snapshotFromECS(&out.Snapshots.Snapshot[0]), nil
}

func snapshotFromECS(s *ecs.Snapshot) *cloud.Snapshot {
	out := &cloud.Snapshot{
		ID:           s.SnapshotId,
		SourceDiskID: s.SourceDiskId,
		ReadyToUse:   s.Status == "accomplished",
	}
	// SourceDiskSize is a string in GiB, e.g. "20".
	if n, err := strconv.ParseInt(strings.TrimSpace(s.SourceDiskSize), 10, 64); err == nil {
		out.SizeGiB = n
	}
	if ts, err := time.Parse(time.RFC3339, s.CreationTime); err == nil {
		out.CreationTime = ts
	}
	return out
}

func (a *alibaba) describeByID(client *ecs.Client, zone, diskID string) (*ecs.Disk, error) {
	in := ecs.CreateDescribeDisksRequest()
	in.RegionId = regionFromZone(zone)
	in.DiskIds = fmt.Sprintf("[\"%s\"]", diskID)
	out, err := client.DescribeDisks(in)
	if err != nil {
		return nil, fmt.Errorf("DescribeDisks %s: %w", diskID, err)
	}
	if len(out.Disks.Disk) == 0 {
		return nil, nil
	}
	return &out.Disks.Disk[0], nil
}

func (a *alibaba) waitDiskStatus(ctx context.Context, client *ecs.Client, zone, diskID string, cond func(*ecs.Disk) bool) error {
	deadline := time.Now().Add(pollTimeout)
	for {
		d, err := a.describeByID(client, zone, diskID)
		if err != nil {
			return err
		}
		if cond(d) {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("disk %s did not reach desired status within %s", diskID, pollTimeout)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pollInterval):
		}
	}
}

func diskFromECS(d *ecs.Disk) *cloud.Disk {
	return &cloud.Disk{
		ID:      d.DiskId,
		SizeGiB: int64(d.Size),
		Zone:    d.ZoneId,
	}
}
