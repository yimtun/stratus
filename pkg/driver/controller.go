package driver

import (
	"context"
	"fmt"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
	"k8s.io/klog/v2"

	"github.com/stratus/csi-driver/pkg/cloud"
)

const giB = 1 << 30

const mountOnlyMessage = "Stratus supports only filesystem (mount) volumes"

func requireMountCapabilities(caps ...*csi.VolumeCapability) error {
	for _, capability := range caps {
		if capability.GetMount() == nil {
			return status.Error(codes.InvalidArgument, mountOnlyMessage)
		}
	}
	return nil
}

// controllerServer implements the cloud-branching half of the driver.
type controllerServer struct {
	csi.UnimplementedControllerServer
	mgr *cloud.Manager
}

func newControllerServer(mgr *cloud.Manager) *controllerServer {
	return &controllerServer{mgr: mgr}
}

// CreateVolume is the crux of Stratus: it reads the cloud out of the selected
// node's topology, then provisions on that cloud. The volumeHandle it returns
// encodes (provider, diskID) so every later call can recover the cloud.
func (c *controllerServer) CreateVolume(ctx context.Context, req *csi.CreateVolumeRequest) (*csi.CreateVolumeResponse, error) {
	if req.GetName() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume name is required")
	}
	if len(req.GetVolumeCapabilities()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "volume capabilities are required")
	}

	if err := requireMountCapabilities(req.GetVolumeCapabilities()...); err != nil {
		return nil, err
	}

	reqs := req.GetAccessibilityRequirements()
	provider, err := providerFromTopology(reqs)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "resolve cloud from topology: %v", err)
	}

	cl, err := c.mgr.Get(provider)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}

	sizeGiB := capacityGiB(req.GetCapacityRange())

	// The AZ comes from the selected node's topology (nodes span many regions /
	// AZs within one cloud). StorageClass parameters only supply a fallback zone
	// and the per-cloud disk type.
	params := req.GetParameters()
	zone := zoneFromTopology(reqs)
	if zone == "" {
		zone = params[string(provider)+"/zone"]
	}
	if zone == "" {
		return nil, status.Errorf(codes.InvalidArgument, "no %q in topology and no %q StorageClass parameter; cannot place disk", cloud.ZoneKey, string(provider)+"/zone")
	}

	createReq := &cloud.CreateDiskRequest{
		Name:     req.GetName(),
		SizeGiB:  sizeGiB,
		Zone:     zone,
		DiskType: params[string(provider)+"/type"],
	}

	// Restore from a snapshot if the PVC has a snapshot data source.
	var contentSource *csi.VolumeContentSource
	if src := req.GetVolumeContentSource(); src != nil {
		snap := src.GetSnapshot()
		if snap == nil {
			return nil, status.Error(codes.InvalidArgument, "only snapshot volume content sources are supported")
		}
		snapProvider, _, snapID, err := cloud.DecodeSnapshotHandle(snap.GetSnapshotId())
		if err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "%v", err)
		}
		if snapProvider != provider {
			return nil, status.Errorf(codes.InvalidArgument, "snapshot is from cloud %q but the volume would be created on %q; cross-cloud restore is not possible", snapProvider, provider)
		}
		createReq.SnapshotID = snapID
		contentSource = src
	}

	klog.Infof("CreateVolume %q -> cloud=%s zone=%s size=%dGiB snapshot=%q", req.GetName(), provider, zone, sizeGiB, createReq.SnapshotID)

	disk, err := cl.CreateDisk(ctx, createReq)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "create disk on %s: %v", provider, err)
	}

	return &csi.CreateVolumeResponse{
		Volume: &csi.Volume{
			VolumeId:      cloud.EncodeVolumeHandle(provider, disk.Zone, disk.ID),
			CapacityBytes: disk.SizeGiB * giB,
			ContentSource: contentSource,
			VolumeContext: map[string]string{
				"cloud":  string(provider),
				"zone":   disk.Zone,
				"diskID": disk.ID,
			},
			// Pin the PV to this cloud AND AZ so the scheduler/attacher never
			// sends it elsewhere — it can only ever attach in the same AZ.
			AccessibleTopology: []*csi.Topology{
				{Segments: map[string]string{
					cloud.CloudProviderKey: string(provider),
					cloud.ZoneKey:          disk.Zone,
				}},
			},
		},
	}, nil
}

func (c *controllerServer) DeleteVolume(ctx context.Context, req *csi.DeleteVolumeRequest) (*csi.DeleteVolumeResponse, error) {
	provider, zone, diskID, err := cloud.DecodeVolumeHandle(req.GetVolumeId())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}
	cl, err := c.mgr.Get(provider)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}
	if err := cl.DeleteDisk(ctx, zone, diskID); err != nil {
		return nil, status.Errorf(codes.Internal, "delete disk %s on %s: %v", diskID, provider, err)
	}
	return &csi.DeleteVolumeResponse{}, nil
}

// ControllerPublishVolume attaches the disk to the node's cloud instance. The
// node is in the same cloud as the disk (the pod is pinned), so we just decode
// the cloud from the handle and call its SDK.
func (c *controllerServer) ControllerPublishVolume(ctx context.Context, req *csi.ControllerPublishVolumeRequest) (*csi.ControllerPublishVolumeResponse, error) {
	provider, zone, diskID, err := cloud.DecodeVolumeHandle(req.GetVolumeId())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}
	if req.GetNodeId() == "" {
		return nil, status.Error(codes.InvalidArgument, "node id is required")
	}
	if err := requireMountCapabilities(req.GetVolumeCapability()); err != nil {
		return nil, err
	}
	cl, err := c.mgr.Get(provider)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}

	devicePath, err := cl.AttachDisk(ctx, zone, diskID, req.GetNodeId())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "attach disk %s to %s on %s: %v", diskID, req.GetNodeId(), provider, err)
	}

	// Hand the node what it needs to find the device: the explicit path if the
	// cloud gave one, plus the serial (== diskID) for by-id lookup.
	publishCtx := map[string]string{"serial": diskID}
	if devicePath != "" {
		publishCtx["devicePath"] = devicePath
	}
	return &csi.ControllerPublishVolumeResponse{PublishContext: publishCtx}, nil
}

func (c *controllerServer) ControllerUnpublishVolume(ctx context.Context, req *csi.ControllerUnpublishVolumeRequest) (*csi.ControllerUnpublishVolumeResponse, error) {
	provider, zone, diskID, err := cloud.DecodeVolumeHandle(req.GetVolumeId())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}
	cl, err := c.mgr.Get(provider)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}
	if err := cl.DetachDisk(ctx, zone, diskID, req.GetNodeId()); err != nil {
		return nil, status.Errorf(codes.Internal, "detach disk %s from %s on %s: %v", diskID, req.GetNodeId(), provider, err)
	}
	return &csi.ControllerUnpublishVolumeResponse{}, nil
}

// ControllerExpandVolume grows the underlying cloud disk. The filesystem is
// resized separately by NodeExpandVolume, so NodeExpansionRequired is true.
func (c *controllerServer) ControllerExpandVolume(ctx context.Context, req *csi.ControllerExpandVolumeRequest) (*csi.ControllerExpandVolumeResponse, error) {
	if cap := req.GetVolumeCapability(); cap != nil {
		if err := requireMountCapabilities(cap); err != nil {
			return nil, err
		}
	}
	provider, zone, diskID, err := cloud.DecodeVolumeHandle(req.GetVolumeId())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}
	cl, err := c.mgr.Get(provider)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}
	newGiB := capacityGiB(req.GetCapacityRange())
	size, err := cl.ExpandDisk(ctx, zone, diskID, newGiB)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "expand disk %s on %s: %v", diskID, provider, err)
	}
	return &csi.ControllerExpandVolumeResponse{
		CapacityBytes:         size * giB,
		NodeExpansionRequired: true,
	}, nil
}

// CreateSnapshot snapshots the source volume on its own cloud. The source cloud
// and zone are recovered from the source volume handle.
func (c *controllerServer) CreateSnapshot(ctx context.Context, req *csi.CreateSnapshotRequest) (*csi.CreateSnapshotResponse, error) {
	if req.GetName() == "" {
		return nil, status.Error(codes.InvalidArgument, "snapshot name is required")
	}
	provider, zone, diskID, err := cloud.DecodeVolumeHandle(req.GetSourceVolumeId())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}
	cl, err := c.mgr.Get(provider)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}
	snap, err := cl.CreateSnapshot(ctx, zone, diskID, req.GetName())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "create snapshot of %s on %s: %v", diskID, provider, err)
	}
	return &csi.CreateSnapshotResponse{
		Snapshot: &csi.Snapshot{
			SnapshotId:     cloud.EncodeSnapshotHandle(provider, zone, snap.ID),
			SourceVolumeId: req.GetSourceVolumeId(),
			SizeBytes:      snap.SizeGiB * giB,
			CreationTime:   timestamppb.New(snap.CreationTime),
			ReadyToUse:     snap.ReadyToUse,
		},
	}, nil
}

func (c *controllerServer) DeleteSnapshot(ctx context.Context, req *csi.DeleteSnapshotRequest) (*csi.DeleteSnapshotResponse, error) {
	provider, zone, snapID, err := cloud.DecodeSnapshotHandle(req.GetSnapshotId())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}
	cl, err := c.mgr.Get(provider)
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}
	if err := cl.DeleteSnapshot(ctx, zone, snapID); err != nil {
		return nil, status.Errorf(codes.Internal, "delete snapshot %s on %s: %v", snapID, provider, err)
	}
	return &csi.DeleteSnapshotResponse{}, nil
}

func (c *controllerServer) ValidateVolumeCapabilities(ctx context.Context, req *csi.ValidateVolumeCapabilitiesRequest) (*csi.ValidateVolumeCapabilitiesResponse, error) {
	if req.GetVolumeId() == "" || len(req.GetVolumeCapabilities()) == 0 {
		return nil, status.Error(codes.InvalidArgument, "volume id and capabilities are required")
	}
	if err := requireMountCapabilities(req.GetVolumeCapabilities()...); err != nil {
		return &csi.ValidateVolumeCapabilitiesResponse{Message: mountOnlyMessage}, nil
	}
	return &csi.ValidateVolumeCapabilitiesResponse{
		Confirmed: &csi.ValidateVolumeCapabilitiesResponse_Confirmed{
			VolumeCapabilities: req.GetVolumeCapabilities(),
		},
	}, nil
}

func (c *controllerServer) ControllerGetCapabilities(context.Context, *csi.ControllerGetCapabilitiesRequest) (*csi.ControllerGetCapabilitiesResponse, error) {
	caps := []csi.ControllerServiceCapability_RPC_Type{
		csi.ControllerServiceCapability_RPC_CREATE_DELETE_VOLUME,
		csi.ControllerServiceCapability_RPC_PUBLISH_UNPUBLISH_VOLUME,
		csi.ControllerServiceCapability_RPC_CREATE_DELETE_SNAPSHOT,
		csi.ControllerServiceCapability_RPC_EXPAND_VOLUME,
	}
	out := make([]*csi.ControllerServiceCapability, 0, len(caps))
	for _, cap := range caps {
		out = append(out, &csi.ControllerServiceCapability{
			Type: &csi.ControllerServiceCapability_Rpc{
				Rpc: &csi.ControllerServiceCapability_RPC{Type: cap},
			},
		})
	}
	return &csi.ControllerGetCapabilitiesResponse{Capabilities: out}, nil
}

// providerFromTopology pulls the cloud out of the accessibility requirements
// forwarded from the selected node. Preferred is tried first, then Requisite.
func providerFromTopology(reqs *csi.TopologyRequirement) (cloud.Provider, error) {
	if reqs == nil {
		return "", fmt.Errorf("no accessibility requirements; is external-provisioner running with --feature-gates=Topology=true and the SC using WaitForFirstConsumer?")
	}
	for _, t := range reqs.GetPreferred() {
		if v, ok := t.GetSegments()[cloud.CloudProviderKey]; ok && v != "" {
			return cloud.Provider(v), nil
		}
	}
	for _, t := range reqs.GetRequisite() {
		if v, ok := t.GetSegments()[cloud.CloudProviderKey]; ok && v != "" {
			return cloud.Provider(v), nil
		}
	}
	return "", fmt.Errorf("topology carries no %q segment", cloud.CloudProviderKey)
}

// zoneFromTopology pulls the AZ out of the accessibility requirements, or ""
// if absent (the caller then falls back to a StorageClass parameter).
func zoneFromTopology(reqs *csi.TopologyRequirement) string {
	if reqs == nil {
		return ""
	}
	for _, t := range reqs.GetPreferred() {
		if v, ok := t.GetSegments()[cloud.ZoneKey]; ok && v != "" {
			return v
		}
	}
	for _, t := range reqs.GetRequisite() {
		if v, ok := t.GetSegments()[cloud.ZoneKey]; ok && v != "" {
			return v
		}
	}
	return ""
}

// capacityGiB rounds the requested capacity up to whole GiB, defaulting to 1GiB.
func capacityGiB(cr *csi.CapacityRange) int64 {
	if cr == nil || cr.GetRequiredBytes() <= 0 {
		return 1
	}
	bytes := cr.GetRequiredBytes()
	g := bytes / giB
	if bytes%giB != 0 {
		g++
	}
	if g < 1 {
		g = 1
	}
	return g
}
