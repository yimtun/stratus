// Package cloud defines the unified per-cloud block-storage interface that the
// Stratus controller dispatches to once it has resolved which cloud a volume
// belongs to.
//
// The whole point of Stratus is that a single StorageClass fans out to several
// clouds. The controller reads the selected node's topology in CreateVolume,
// branches to the matching Cloud implementation here, and from then on the
// volumeHandle carries enough information ((provider, real disk id)) to find the
// cloud again on Delete/Attach/Detach.
package cloud

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// Provider identifies a supported cloud.
type Provider string

const (
	AWS          Provider = "aws"
	GCP          Provider = "gcp"
	Azure        Provider = "azure"
	AlibabaCloud Provider = "alibabacloud"
	TencentCloud Provider = "tencentcloud"
)

// Topology keys carried from the selected node into CreateVolume. A single k8s
// cluster spans clouds, and within each cloud nodes span many regions / VPCs /
// AZs, so the topology must pin both the cloud (which SDK) and the AZ (where the
// disk physically lives). The Node plugin reports these from
// NodeGetInfo.AccessibleTopology; external-provisioner forwards the selected
// node's values into CreateVolumeRequest.AccessibilityRequirements.
const (
	// CloudProviderKey identifies the cloud detected by the Stratus node plugin.
	CloudProviderKey = "topology.stratus.yimtun.github.io/cloud-provider"

	// ZoneKey identifies the physical cloud availability zone of the node.
	ZoneKey = "topology.stratus.yimtun.github.io/zone"
)

// CSINameTagKey is the cloud tag/label under which implementations store the CSI
// volume Name, so a retried CreateVolume can find the disk it already created
// (idempotency lookup by GetDiskByName).
const CSINameTagKey = "stratus-csi-name"

// Disk is a block volume that exists on some cloud.
type Disk struct {
	// ID is the real cloud disk id (e.g. EBS vol-xxx, CBS disk-xxx).
	ID string
	// SizeGiB is the provisioned size in GiB.
	SizeGiB int64
	// Zone is the cloud availability zone the disk lives in.
	Zone string
}

// CreateDiskRequest is the cloud-agnostic input to CreateDisk.
type CreateDiskRequest struct {
	// Name is the CSI volume name. Clouds must use it as the idempotency key
	// (tag/label) so a retried CreateVolume returns the same disk.
	Name string
	// SizeGiB is the requested size in GiB.
	SizeGiB int64
	// Zone is the cloud AZ to place the disk in, taken from the selected node's
	// topology. Required by every cloud SDK.
	Zone string
	// DiskType is the cloud-specific volume type (e.g. CLOUD_SSD, gp3). Empty
	// means the implementation picks a sensible default.
	DiskType string
	// SnapshotID, if set, restores the new disk from that cloud snapshot
	// (the raw cloud snapshot id, already decoded from the snapshot handle).
	SnapshotID string
}

// Snapshot is a point-in-time snapshot of a disk on some cloud.
type Snapshot struct {
	// ID is the real cloud snapshot id.
	ID string
	// SourceDiskID is the disk the snapshot was taken from.
	SourceDiskID string
	// SizeGiB is the logical size of the source disk in GiB.
	SizeGiB int64
	// ReadyToUse is true once the snapshot is usable for restore.
	ReadyToUse bool
	// CreationTime is when the snapshot was created.
	CreationTime time.Time
}

// Cloud is the unified block-storage interface every supported cloud implements.
// Every mutating call carries the disk's zone: nodes span many regions, so the
// implementation needs the zone to derive the region and target the right SDK
// endpoint. Implementations must be idempotent where CSI requires it (CreateDisk
// keyed on Name; Delete/Detach are no-ops if the resource is already gone).
type Cloud interface {
	// Provider returns which cloud this implementation talks to.
	Provider() Provider

	// CreateDisk provisions a disk in req.Zone, or returns the existing one if a
	// disk with the same Name already exists (idempotency).
	CreateDisk(ctx context.Context, req *CreateDiskRequest) (*Disk, error)

	// DeleteDisk removes a disk by id in the given zone. It must succeed (no
	// error) if the disk is already gone.
	DeleteDisk(ctx context.Context, zone, diskID string) error

	// AttachDisk attaches diskID to the cloud instance and returns the device
	// path the OS will see (e.g. /dev/vdb), or "" if the cloud does not report
	// one. It must be idempotent if the disk is already attached to the same
	// instance.
	AttachDisk(ctx context.Context, zone, diskID, instanceID string) (devicePath string, err error)

	// DetachDisk detaches diskID from the instance. No-op if already detached.
	DetachDisk(ctx context.Context, zone, diskID, instanceID string) error

	// GetDiskByName looks a disk up by its CSI Name within zone, for
	// idempotency. Returns (nil, nil) when no such disk exists.
	GetDiskByName(ctx context.Context, zone, name string) (*Disk, error)

	// ExpandDisk grows the disk to newSizeGiB and returns the resulting size.
	// It must be idempotent: if the disk is already at least that big, it
	// returns the current size without error.
	ExpandDisk(ctx context.Context, zone, diskID string, newSizeGiB int64) (int64, error)

	// CreateSnapshot snapshots sourceDiskID (which lives in zone), keyed on name
	// for idempotency, returning the existing snapshot if one already exists.
	CreateSnapshot(ctx context.Context, zone, sourceDiskID, name string) (*Snapshot, error)

	// DeleteSnapshot removes a snapshot by id. No-op if already gone.
	DeleteSnapshot(ctx context.Context, zone, snapshotID string) error

	// GetSnapshotByName looks a snapshot up by its CSI Name, for idempotency.
	// Returns (nil, nil) when no such snapshot exists.
	GetSnapshotByName(ctx context.Context, zone, name string) (*Snapshot, error)
}

const volumeHandleSep = "/"

// EncodeVolumeHandle builds the CSI volumeHandle as "<provider>/<zone>/<diskID>".
// This is the only durable place the cloud+zone is stored, so Delete/Attach can
// recover which cloud and region a volume belongs to without re-reading topology.
func EncodeVolumeHandle(p Provider, zone, diskID string) string {
	return string(p) + volumeHandleSep + zone + volumeHandleSep + diskID
}

// DecodeVolumeHandle splits a volumeHandle back into (provider, zone, diskID).
func DecodeVolumeHandle(handle string) (provider Provider, zone, diskID string, err error) {
	parts := strings.SplitN(handle, volumeHandleSep, 3)
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return "", "", "", fmt.Errorf("malformed volume handle %q, want <provider>/<zone>/<diskID>", handle)
	}
	return Provider(parts[0]), parts[1], parts[2], nil
}

// EncodeSnapshotHandle builds the CSI snapshotHandle as
// "<provider>/<zone>/<snapshotID>". Zone is the source disk's zone, used only to
// recover the region for Delete/restore (snapshots are regional resources).
func EncodeSnapshotHandle(p Provider, zone, snapshotID string) string {
	return string(p) + volumeHandleSep + zone + volumeHandleSep + snapshotID
}

// DecodeSnapshotHandle splits a snapshotHandle into (provider, zone, snapshotID).
func DecodeSnapshotHandle(handle string) (provider Provider, zone, snapshotID string, err error) {
	parts := strings.SplitN(handle, volumeHandleSep, 3)
	if len(parts) != 3 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return "", "", "", fmt.Errorf("malformed snapshot handle %q, want <provider>/<zone>/<snapshotID>", handle)
	}
	return Provider(parts[0]), parts[1], parts[2], nil
}
