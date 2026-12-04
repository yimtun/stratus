// Package aws implements cloud.Cloud against Amazon EBS. Patterns follow
// kubernetes-sigs/aws-ebs-csi-driver (Apache-2.0).
//
// Credentials and region default resolution use the standard AWS SDK chain
// (env, shared config, IAM role). The region is derived from the disk's zone; an
// EC2 client is built and cached per region on demand.
package aws

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/ec2"
	"github.com/aws/aws-sdk-go-v2/service/ec2/types"

	"github.com/stratus/csi-driver/pkg/cloud"
)

const (
	defaultVolumeType = "gp3"

	pollInterval = 5 * time.Second
	pollTimeout  = 2 * time.Minute
)

// candidateDevices are the device names EBS attach can request. On Nitro
// instances the actual OS device is an NVMe node resolved by volume id; the name
// is still required by the AttachVolume API and must be unique on the instance.
var candidateDevices = func() []string {
	var out []string
	for c := 'b'; c <= 'z'; c++ {
		out = append(out, "/dev/xvd"+string(c))
	}
	return out
}()

type ebs struct {
	mu      sync.Mutex
	clients map[string]*ec2.Client // keyed by region
}

func init() {
	cloud.Register(cloud.AWS, func() (cloud.Cloud, error) {
		return &ebs{clients: map[string]*ec2.Client{}}, nil
	})
}

func (e *ebs) Provider() cloud.Provider { return cloud.AWS }

// regionFromZone strips the trailing AZ letters, e.g. us-east-1a -> us-east-1.
func regionFromZone(zone string) string {
	return strings.TrimRight(zone, "abcdefghijklmnopqrstuvwxyz")
}

func (e *ebs) clientForZone(ctx context.Context, zone string) (*ec2.Client, error) {
	region := regionFromZone(zone)
	if region == "" {
		return nil, fmt.Errorf("cannot derive region from zone %q", zone)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if c, ok := e.clients[region]; ok {
		return c, nil
	}
	cfg, err := awsconfig.LoadDefaultConfig(ctx, awsconfig.WithRegion(region))
	if err != nil {
		return nil, fmt.Errorf("load AWS config for region %s: %w", region, err)
	}
	c := ec2.NewFromConfig(cfg)
	e.clients[region] = c
	return c, nil
}

func (e *ebs) CreateDisk(ctx context.Context, req *cloud.CreateDiskRequest) (*cloud.Disk, error) {
	if req.Zone == "" {
		return nil, fmt.Errorf("aws: zone is required to create a volume")
	}

	if existing, err := e.GetDiskByName(ctx, req.Zone, req.Name); err != nil {
		return nil, err
	} else if existing != nil {
		return existing, nil
	}

	client, err := e.clientForZone(ctx, req.Zone)
	if err != nil {
		return nil, err
	}

	volType := req.DiskType
	if volType == "" {
		volType = defaultVolumeType
	}

	input := &ec2.CreateVolumeInput{
		AvailabilityZone: aws.String(req.Zone),
		Size:             aws.Int32(int32(req.SizeGiB)),
		VolumeType:       types.VolumeType(volType),
		ClientToken:      aws.String(req.Name), // idempotency at the EC2 layer
		TagSpecifications: []types.TagSpecification{{
			ResourceType: types.ResourceTypeVolume,
			Tags: []types.Tag{
				{Key: aws.String(cloud.CSINameTagKey), Value: aws.String(req.Name)},
				{Key: aws.String("Name"), Value: aws.String(req.Name)},
			},
		}},
	}
	if req.SnapshotID != "" {
		input.SnapshotId = aws.String(req.SnapshotID)
	}
	out, err := client.CreateVolume(ctx, input)
	if err != nil {
		return nil, fmt.Errorf("CreateVolume: %w", err)
	}
	volumeID := aws.ToString(out.VolumeId)

	if err := e.waitVolume(ctx, client, volumeID, func(v *types.Volume) bool {
		return v != nil && (v.State == types.VolumeStateAvailable || v.State == types.VolumeStateInUse)
	}); err != nil {
		return nil, err
	}
	return &cloud.Disk{ID: volumeID, SizeGiB: req.SizeGiB, Zone: req.Zone}, nil
}

func (e *ebs) GetDiskByName(ctx context.Context, zone, name string) (*cloud.Disk, error) {
	client, err := e.clientForZone(ctx, zone)
	if err != nil {
		return nil, err
	}
	out, err := client.DescribeVolumes(ctx, &ec2.DescribeVolumesInput{
		Filters: []types.Filter{{
			Name:   aws.String("tag:" + cloud.CSINameTagKey),
			Values: []string{name},
		}},
	})
	if err != nil {
		return nil, fmt.Errorf("DescribeVolumes: %w", err)
	}
	if len(out.Volumes) == 0 {
		return nil, nil
	}
	return diskFromEC2(&out.Volumes[0]), nil
}

func (e *ebs) DeleteDisk(ctx context.Context, zone, diskID string) error {
	client, err := e.clientForZone(ctx, zone)
	if err != nil {
		return err
	}
	v, err := e.describeByID(ctx, client, diskID)
	if err != nil {
		return err
	}
	if v == nil {
		return nil // already gone
	}
	if _, err := client.DeleteVolume(ctx, &ec2.DeleteVolumeInput{VolumeId: aws.String(diskID)}); err != nil {
		return fmt.Errorf("DeleteVolume %s: %w", diskID, err)
	}
	return nil
}

func (e *ebs) AttachDisk(ctx context.Context, zone, diskID, instanceID string) (string, error) {
	client, err := e.clientForZone(ctx, zone)
	if err != nil {
		return "", err
	}
	v, err := e.describeByID(ctx, client, diskID)
	if err != nil {
		return "", err
	}
	if v == nil {
		return "", fmt.Errorf("volume %s not found", diskID)
	}
	for _, att := range v.Attachments {
		if aws.ToString(att.InstanceId) == instanceID {
			return aws.ToString(att.Device), nil // already attached here
		}
		return "", fmt.Errorf("volume %s is already attached to another instance %s", diskID, aws.ToString(att.InstanceId))
	}

	device, err := e.pickDevice(ctx, client, instanceID)
	if err != nil {
		return "", err
	}
	if _, err := client.AttachVolume(ctx, &ec2.AttachVolumeInput{
		VolumeId:   aws.String(diskID),
		InstanceId: aws.String(instanceID),
		Device:     aws.String(device),
	}); err != nil {
		return "", fmt.Errorf("AttachVolume %s -> %s: %w", diskID, instanceID, err)
	}

	if err := e.waitVolume(ctx, client, diskID, func(v *types.Volume) bool {
		return v != nil && len(v.Attachments) > 0 && v.Attachments[0].State == types.VolumeAttachmentStateAttached
	}); err != nil {
		return "", err
	}
	return device, nil
}

func (e *ebs) DetachDisk(ctx context.Context, zone, diskID, instanceID string) error {
	client, err := e.clientForZone(ctx, zone)
	if err != nil {
		return err
	}
	v, err := e.describeByID(ctx, client, diskID)
	if err != nil {
		return err
	}
	if v == nil || len(v.Attachments) == 0 {
		return nil // already detached
	}
	if _, err := client.DetachVolume(ctx, &ec2.DetachVolumeInput{
		VolumeId:   aws.String(diskID),
		InstanceId: aws.String(instanceID),
	}); err != nil {
		return fmt.Errorf("DetachVolume %s: %w", diskID, err)
	}
	return e.waitVolume(ctx, client, diskID, func(v *types.Volume) bool {
		return v == nil || len(v.Attachments) == 0 || v.State == types.VolumeStateAvailable
	})
}

func (e *ebs) ExpandDisk(ctx context.Context, zone, diskID string, newSizeGiB int64) (int64, error) {
	client, err := e.clientForZone(ctx, zone)
	if err != nil {
		return 0, err
	}
	v, err := e.describeByID(ctx, client, diskID)
	if err != nil {
		return 0, err
	}
	if v == nil {
		return 0, fmt.Errorf("volume %s not found", diskID)
	}
	if int64(aws.ToInt32(v.Size)) >= newSizeGiB {
		return int64(aws.ToInt32(v.Size)), nil // already large enough (idempotent)
	}
	if _, err := client.ModifyVolume(ctx, &ec2.ModifyVolumeInput{
		VolumeId: aws.String(diskID),
		Size:     aws.Int32(int32(newSizeGiB)),
	}); err != nil {
		return 0, fmt.Errorf("ModifyVolume %s: %w", diskID, err)
	}
	return newSizeGiB, nil
}

func (e *ebs) CreateSnapshot(ctx context.Context, zone, sourceDiskID, name string) (*cloud.Snapshot, error) {
	if existing, err := e.GetSnapshotByName(ctx, zone, name); err != nil {
		return nil, err
	} else if existing != nil {
		return existing, nil
	}
	client, err := e.clientForZone(ctx, zone)
	if err != nil {
		return nil, err
	}
	out, err := client.CreateSnapshot(ctx, &ec2.CreateSnapshotInput{
		VolumeId: aws.String(sourceDiskID),
		TagSpecifications: []types.TagSpecification{{
			ResourceType: types.ResourceTypeSnapshot,
			Tags: []types.Tag{
				{Key: aws.String(cloud.CSINameTagKey), Value: aws.String(name)},
				{Key: aws.String("Name"), Value: aws.String(name)},
			},
		}},
	})
	if err != nil {
		return nil, fmt.Errorf("CreateSnapshot: %w", err)
	}
	return &cloud.Snapshot{
		ID:           aws.ToString(out.SnapshotId),
		SourceDiskID: aws.ToString(out.VolumeId),
		SizeGiB:      int64(aws.ToInt32(out.VolumeSize)),
		ReadyToUse:   out.State == types.SnapshotStateCompleted,
		CreationTime: aws.ToTime(out.StartTime),
	}, nil
}

func (e *ebs) DeleteSnapshot(ctx context.Context, zone, snapshotID string) error {
	client, err := e.clientForZone(ctx, zone)
	if err != nil {
		return err
	}
	if _, err := client.DeleteSnapshot(ctx, &ec2.DeleteSnapshotInput{SnapshotId: aws.String(snapshotID)}); err != nil {
		if strings.Contains(err.Error(), "InvalidSnapshot.NotFound") {
			return nil
		}
		return fmt.Errorf("DeleteSnapshot %s: %w", snapshotID, err)
	}
	return nil
}

func (e *ebs) GetSnapshotByName(ctx context.Context, zone, name string) (*cloud.Snapshot, error) {
	client, err := e.clientForZone(ctx, zone)
	if err != nil {
		return nil, err
	}
	out, err := client.DescribeSnapshots(ctx, &ec2.DescribeSnapshotsInput{
		Filters: []types.Filter{{
			Name:   aws.String("tag:" + cloud.CSINameTagKey),
			Values: []string{name},
		}},
	})
	if err != nil {
		return nil, fmt.Errorf("DescribeSnapshots: %w", err)
	}
	if len(out.Snapshots) == 0 {
		return nil, nil
	}
	s := out.Snapshots[0]
	return &cloud.Snapshot{
		ID:           aws.ToString(s.SnapshotId),
		SourceDiskID: aws.ToString(s.VolumeId),
		SizeGiB:      int64(aws.ToInt32(s.VolumeSize)),
		ReadyToUse:   s.State == types.SnapshotStateCompleted,
		CreationTime: aws.ToTime(s.StartTime),
	}, nil
}

// pickDevice returns a device name not currently in use on the instance.
func (e *ebs) pickDevice(ctx context.Context, client *ec2.Client, instanceID string) (string, error) {
	out, err := client.DescribeVolumes(ctx, &ec2.DescribeVolumesInput{
		Filters: []types.Filter{{
			Name:   aws.String("attachment.instance-id"),
			Values: []string{instanceID},
		}},
	})
	if err != nil {
		return "", fmt.Errorf("DescribeVolumes for instance %s: %w", instanceID, err)
	}
	used := map[string]bool{}
	for _, v := range out.Volumes {
		for _, att := range v.Attachments {
			used[aws.ToString(att.Device)] = true
		}
	}
	for _, d := range candidateDevices {
		if !used[d] {
			return d, nil
		}
	}
	return "", fmt.Errorf("no free device name on instance %s", instanceID)
}

func (e *ebs) describeByID(ctx context.Context, client *ec2.Client, diskID string) (*types.Volume, error) {
	out, err := client.DescribeVolumes(ctx, &ec2.DescribeVolumesInput{VolumeIds: []string{diskID}})
	if err != nil {
		// A not-found volume surfaces as an API error; treat it as absent.
		if strings.Contains(err.Error(), "InvalidVolume.NotFound") {
			return nil, nil
		}
		return nil, fmt.Errorf("DescribeVolumes %s: %w", diskID, err)
	}
	if len(out.Volumes) == 0 {
		return nil, nil
	}
	return &out.Volumes[0], nil
}

func (e *ebs) waitVolume(ctx context.Context, client *ec2.Client, diskID string, cond func(*types.Volume) bool) error {
	deadline := time.Now().Add(pollTimeout)
	for {
		v, err := e.describeByID(ctx, client, diskID)
		if err != nil {
			return err
		}
		if cond(v) {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("volume %s did not reach desired state within %s", diskID, pollTimeout)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pollInterval):
		}
	}
}

func diskFromEC2(v *types.Volume) *cloud.Disk {
	return &cloud.Disk{
		ID:      aws.ToString(v.VolumeId),
		SizeGiB: int64(aws.ToInt32(v.Size)),
		Zone:    aws.ToString(v.AvailabilityZone),
	}
}
