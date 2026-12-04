package driver

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"
	"k8s.io/mount-utils"
	utilexec "k8s.io/utils/exec"

	"github.com/stratus/csi-driver/pkg/cloud"
)

// nodeServer implements the cloud-agnostic half of the driver: format and mount
// the block device the controller attached. No cloud SDK calls happen here.
type nodeServer struct {
	csi.UnimplementedNodeServer
	opts    Options
	mounter *mount.SafeFormatAndMount
}

func newNodeServer(opts Options) *nodeServer {
	return &nodeServer{
		opts: opts,
		mounter: &mount.SafeFormatAndMount{
			Interface: mount.New(""),
			Exec:      utilexec.New(),
		},
	}
}

// NodeStageVolume formats (if needed) and mounts the device at the staging path.
func (n *nodeServer) NodeStageVolume(ctx context.Context, req *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error) {
	stagingPath := req.GetStagingTargetPath()
	if req.GetVolumeId() == "" || stagingPath == "" || req.GetVolumeCapability() == nil {
		return nil, status.Error(codes.InvalidArgument, "volume id, staging path and capability are required")
	}

	if err := requireMountCapabilities(req.GetVolumeCapability()); err != nil {
		return nil, err
	}

	devicePath, err := resolveDevice(req.GetPublishContext())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "%v", err)
	}

	if err := os.MkdirAll(stagingPath, 0o750); err != nil {
		return nil, status.Errorf(codes.Internal, "mkdir staging path: %v", err)
	}

	notMnt, err := n.mounter.IsLikelyNotMountPoint(stagingPath)
	if err != nil && !os.IsNotExist(err) {
		return nil, status.Errorf(codes.Internal, "check mount point: %v", err)
	}
	if !notMnt {
		return &csi.NodeStageVolumeResponse{}, nil // already staged (idempotent)
	}

	fsType := req.GetVolumeCapability().GetMount().GetFsType()
	if fsType == "" {
		fsType = "ext4"
	}
	opts := req.GetVolumeCapability().GetMount().GetMountFlags()

	klog.Infof("NodeStageVolume: formatting(if empty) and mounting %s -> %s (%s)", devicePath, stagingPath, fsType)
	if err := n.mounter.FormatAndMount(devicePath, stagingPath, fsType, opts); err != nil {
		return nil, status.Errorf(codes.Internal, "format and mount %s: %v", devicePath, err)
	}
	return &csi.NodeStageVolumeResponse{}, nil
}

func (n *nodeServer) NodeUnstageVolume(ctx context.Context, req *csi.NodeUnstageVolumeRequest) (*csi.NodeUnstageVolumeResponse, error) {
	stagingPath := req.GetStagingTargetPath()
	if req.GetVolumeId() == "" || stagingPath == "" {
		return nil, status.Error(codes.InvalidArgument, "volume id and staging path are required")
	}
	if err := mount.CleanupMountPoint(stagingPath, n.mounter, true); err != nil {
		return nil, status.Errorf(codes.Internal, "unstage %s: %v", stagingPath, err)
	}
	return &csi.NodeUnstageVolumeResponse{}, nil
}

// NodePublishVolume bind-mounts the staged volume into the pod's target path.
func (n *nodeServer) NodePublishVolume(ctx context.Context, req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
	stagingPath := req.GetStagingTargetPath()
	targetPath := req.GetTargetPath()
	if req.GetVolumeId() == "" || stagingPath == "" || targetPath == "" {
		return nil, status.Error(codes.InvalidArgument, "volume id, staging path and target path are required")
	}

	if err := requireMountCapabilities(req.GetVolumeCapability()); err != nil {
		return nil, err
	}

	if err := os.MkdirAll(targetPath, 0o750); err != nil {
		return nil, status.Errorf(codes.Internal, "mkdir target path: %v", err)
	}
	notMnt, err := n.mounter.IsLikelyNotMountPoint(targetPath)
	if err != nil && !os.IsNotExist(err) {
		return nil, status.Errorf(codes.Internal, "check mount point: %v", err)
	}
	if !notMnt {
		return &csi.NodePublishVolumeResponse{}, nil // already published
	}

	opts := []string{"bind"}
	if req.GetReadonly() {
		opts = append(opts, "ro")
	}
	opts = append(opts, req.GetVolumeCapability().GetMount().GetMountFlags()...)

	fsType := req.GetVolumeCapability().GetMount().GetFsType()
	if fsType == "" {
		fsType = "ext4"
	}
	if err := n.mounter.Mount(stagingPath, targetPath, fsType, opts); err != nil {
		return nil, status.Errorf(codes.Internal, "bind mount %s -> %s: %v", stagingPath, targetPath, err)
	}
	return &csi.NodePublishVolumeResponse{}, nil
}

func (n *nodeServer) NodeUnpublishVolume(ctx context.Context, req *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error) {
	targetPath := req.GetTargetPath()
	if req.GetVolumeId() == "" || targetPath == "" {
		return nil, status.Error(codes.InvalidArgument, "volume id and target path are required")
	}
	if err := mount.CleanupMountPoint(targetPath, n.mounter, true); err != nil {
		return nil, status.Errorf(codes.Internal, "unpublish %s: %v", targetPath, err)
	}
	return &csi.NodeUnpublishVolumeResponse{}, nil
}

func (n *nodeServer) NodeGetCapabilities(context.Context, *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
	rpcs := []csi.NodeServiceCapability_RPC_Type{
		csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME,
		csi.NodeServiceCapability_RPC_EXPAND_VOLUME,
	}
	caps := make([]*csi.NodeServiceCapability, 0, len(rpcs))
	for _, r := range rpcs {
		caps = append(caps, &csi.NodeServiceCapability{
			Type: &csi.NodeServiceCapability_Rpc{
				Rpc: &csi.NodeServiceCapability_RPC{Type: r},
			},
		})
	}
	return &csi.NodeGetCapabilitiesResponse{Capabilities: caps}, nil
}

// NodeExpandVolume grows the filesystem after the controller grew the disk. The
// device is found by the disk serial (== id decoded from the volume handle).
func (n *nodeServer) NodeExpandVolume(ctx context.Context, req *csi.NodeExpandVolumeRequest) (*csi.NodeExpandVolumeResponse, error) {
	if req.GetVolumeId() == "" || req.GetVolumePath() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume id and volume path are required")
	}
	if cap := req.GetVolumeCapability(); cap != nil {
		if err := requireMountCapabilities(cap); err != nil {
			return nil, err
		}
	}
	provider, _, diskID, err := cloud.DecodeVolumeHandle(req.GetVolumeId())
	if err != nil {
		return nil, status.Errorf(codes.InvalidArgument, "%v", err)
	}
	var devicePath string
	if provider == cloud.Azure || provider == cloud.GCP {
		devicePath, _, err = mount.GetDeviceNameFromMount(n.mounter.Interface, req.GetVolumePath())
		if err != nil || !strings.HasPrefix(devicePath, "/dev/") {
			return nil, status.Errorf(codes.FailedPrecondition, "cannot resolve mounted block device for %s", req.GetVolumePath())
		}
	} else {
		devicePath = findByIDSerial(diskID)
	}
	if devicePath == "" {
		return nil, status.Errorf(codes.Internal, "could not find device for volume %s", req.GetVolumeId())
	}
	resizer := mount.NewResizeFs(utilexec.New())
	if _, err := resizer.Resize(devicePath, req.GetVolumePath()); err != nil {
		return nil, status.Errorf(codes.Internal, "resize filesystem on %s: %v", devicePath, err)
	}
	return &csi.NodeExpandVolumeResponse{}, nil
}

// NodeGetInfo reports this node's id (the cloud instance id, used for attach)
// and its cloud + AZ topology, which external-provisioner forwards into
// CreateVolume so the disk is created on the right cloud and in the same AZ.
func (n *nodeServer) NodeGetInfo(context.Context, *csi.NodeGetInfoRequest) (*csi.NodeGetInfoResponse, error) {
	segments := map[string]string{
		cloud.CloudProviderKey: n.opts.CloudProvider,
	}
	if n.opts.Zone != "" {
		segments[cloud.ZoneKey] = n.opts.Zone
	}
	return &csi.NodeGetInfoResponse{
		NodeId:             n.opts.NodeID,
		AccessibleTopology: &csi.Topology{Segments: segments},
	}, nil
}

const (
	// deviceSettleTimeout bounds how long we wait for udev to create the
	// /dev/disk/by-id symlink after the controller attaches the disk.
	deviceSettleTimeout  = 30 * time.Second
	deviceSettleInterval = time.Second
)

// devByID is the directory of stable disk-id symlinks; a var so tests can point
// it at a fixture directory.
var devByID = "/dev/disk/by-id"

// resolveDevice finds the block device for a published volume by its serial
// (== cloud disk id) under /dev/disk/by-id, falling back to an explicit
// devicePath. It tolerates udev lag by polling until the link appears.
//
// Matching is normalized (lowercase, dashes stripped) so a single rule works
// across buses:
//   - Tencent/Alibaba virtio:  virtio-disk-xxxx        contains "disk-xxxx"
//   - AWS EBS NVMe (Nitro):    nvme-Amazon_Elastic_Block_Store_vol0abc
//     where the volume id "vol-0abc" appears WITHOUT its dash, so a plain
//     substring match would miss it — stripping dashes on both sides fixes it.
func resolveDevice(publishCtx map[string]string) (string, error) {
	serial := publishCtx["serial"]
	explicit := publishCtx["devicePath"]
	if serial == "" && explicit == "" {
		return "", fmt.Errorf("publish context has neither devicePath nor serial")
	}

	deadline := time.Now().Add(deviceSettleTimeout)
	for {
		if serial != "" && !strings.HasPrefix(explicit, "/dev/disk/azure/") && !strings.HasPrefix(explicit, "/dev/disk/by-id/google-") {
			if dev := findByIDSerial(serial); dev != "" {
				return dev, nil
			}
		}
		if explicit != "" {
			if dev, err := filepath.EvalSymlinks(explicit); err == nil {
				return dev, nil
			}
		}
		if time.Now().After(deadline) {
			return "", fmt.Errorf("no device matched serial %q (devicePath %q) under %s after %s", serial, explicit, devByID, deviceSettleTimeout)
		}
		time.Sleep(deviceSettleInterval)
	}
}

// findByIDSerial scans /dev/disk/by-id for a link whose normalized name contains
// the normalized serial, and returns the resolved /dev path (or "" if none).
func findByIDSerial(serial string) string {
	entries, err := os.ReadDir(devByID)
	if err != nil {
		return "" // dir may not exist yet; caller retries
	}
	want := normalizeSerial(serial)
	for _, e := range entries {
		name := e.Name()
		const aliNVMe = "nvme-Alibaba_Cloud_Elastic_Block_Storage_"
		if suffix, ok := strings.CutPrefix(name, aliNVMe); ok && strings.HasPrefix(serial, "d-") {
			// Alibaba NVMe exposes the disk ID without its API prefix. Match
			// only the whole disk, including udev's namespace-1 alias.
			id := strings.TrimPrefix(serial, "d-")
			if id == "" || (suffix != id && suffix != id+"_1") {
				continue
			}
		} else if !strings.Contains(normalizeSerial(name), want) {
			continue
		}
		dev, err := filepath.EvalSymlinks(filepath.Join(devByID, e.Name()))
		if err != nil || !strings.HasPrefix(dev, "/dev/") {
			continue
		}
		return dev
	}
	return ""
}

// normalizeSerial lowercases and strips dashes so disk ids match regardless of
// how each cloud's bus encodes them in the device serial.
func normalizeSerial(s string) string {
	return strings.ToLower(strings.ReplaceAll(s, "-", ""))
}
