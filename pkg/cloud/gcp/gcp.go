// Package gcp provisions zonal Google Compute Engine Persistent Disks.
package gcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path"
	"strings"
	"time"

	"github.com/stratus/csi-driver/pkg/cloud"
	compute "google.golang.org/api/compute/v1"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
)

type backend struct {
	api     *compute.Service
	project string
}

func init() { cloud.Register(cloud.GCP, newBackend) }

func newBackend() (cloud.Cloud, error) {
	raw := []byte(os.Getenv("GOOGLE_CREDENTIALS_JSON"))
	var cfg struct {
		Project string `json:"project_id"`
		Type    string `json:"type"`
	}
	if err := json.Unmarshal(raw, &cfg); err != nil || cfg.Project == "" || cfg.Type != "service_account" {
		return nil, errors.New("GOOGLE_CREDENTIALS_JSON must contain a service account with project_id")
	}
	api, err := compute.NewService(context.Background(), option.WithAuthCredentialsJSON(option.ServiceAccount, raw))
	if err != nil {
		return nil, err
	}
	return &backend{api, cfg.Project}, nil
}

func (*backend) Provider() cloud.Provider { return cloud.GCP }

func missing(err error) bool {
	var e *googleapi.Error
	return errors.As(err, &e) && e.Code == http.StatusNotFound
}

func (b *backend) wait(ctx context.Context, zone string, op *compute.Operation, err error) error {
	if err != nil {
		return err
	}
	for op.Status != "DONE" {
		if zone == "" {
			op, err = b.api.GlobalOperations.Wait(b.project, op.Name).Context(ctx).Do()
		} else {
			op, err = b.api.ZoneOperations.Wait(b.project, zone, op.Name).Context(ctx).Do()
		}
		if err != nil {
			return err
		}
	}
	if op.Error != nil {
		for _, detail := range op.Error.Errors {
			return fmt.Errorf("GCE operation %s: %s: %s", op.Name, detail.Code, detail.Message)
		}
		return fmt.Errorf("GCE operation %s failed", op.Name)
	}
	return nil
}

func (b *backend) disk(ctx context.Context, z, id string) (*compute.Disk, error) {
	d, err := b.api.Disks.Get(b.project, z, id).Context(ctx).Do()
	if missing(err) {
		return nil, nil
	}
	return d, err
}

func diskInfo(d *compute.Disk) (*cloud.Disk, error) {
	if d.Status != "READY" {
		return nil, fmt.Errorf("disk %s status %s", d.Name, d.Status)
	}
	return &cloud.Disk{ID: d.Name, SizeGiB: d.SizeGb, Zone: path.Base(d.Zone)}, nil
}

func (b *backend) GetDiskByName(ctx context.Context, z, name string) (*cloud.Disk, error) {
	id := cloud.ResourceName(name)
	d, err := b.disk(ctx, z, id)
	if err != nil || d == nil {
		return nil, err
	}
	if d.Labels[cloud.CSINameTagKey] != id {
		return nil, fmt.Errorf("existing disk %s has different ownership", id)
	}
	return diskInfo(d)
}

func (b *backend) CreateDisk(ctx context.Context, r *cloud.CreateDiskRequest) (*cloud.Disk, error) {
	id := cloud.ResourceName(r.Name)
	typ := r.DiskType
	if typ == "" {
		typ = "pd-standard"
	}
	size := r.SizeGiB
	switch typ {
	case "pd-standard", "pd-balanced", "pd-ssd":
		if size < 10 {
			return nil, fmt.Errorf("%s requires at least 10 GiB", typ)
		}
	default:
		return nil, fmt.Errorf("unsupported zonal disk type %q", typ)
	}
	d, err := b.disk(ctx, r.Zone, id)
	if err != nil {
		return nil, err
	}
	if d == nil {
		spec := &compute.Disk{Name: id, Type: "zones/" + r.Zone + "/diskTypes/" + typ, SizeGb: size, Labels: map[string]string{cloud.CSINameTagKey: id}}
		if r.SnapshotID != "" {
			spec.SourceSnapshot = "projects/" + b.project + "/global/snapshots/" + r.SnapshotID
		}
		op, err := b.api.Disks.Insert(b.project, r.Zone, spec).Context(ctx).Do()
		if err = b.wait(ctx, r.Zone, op, err); err != nil {
			return nil, err
		}
		d, err = b.disk(ctx, r.Zone, id)
		if err != nil {
			return nil, err
		}
	}
	if d == nil || d.Labels[cloud.CSINameTagKey] != id || d.SizeGb < size || path.Base(d.Type) != typ || (r.SnapshotID != "" && path.Base(d.SourceSnapshot) != r.SnapshotID) || (r.SnapshotID == "" && d.SourceSnapshot != "") {
		return nil, fmt.Errorf("disk %s incompatible with request", id)
	}
	return diskInfo(d)
}

func (b *backend) DeleteDisk(ctx context.Context, z, id string) error {
	op, err := b.api.Disks.Delete(b.project, z, id).Context(ctx).Do()
	if missing(err) {
		return nil
	}
	return b.wait(ctx, z, op, err)
}

func (b *backend) instance(ctx context.Context, z, node string) (*compute.Instance, error) {
	parts := strings.Split(node, "/")
	if len(parts) != 3 || parts[0] != b.project || parts[1] != z {
		return nil, fmt.Errorf("node %q outside target project or zone", node)
	}
	return b.api.Instances.Get(b.project, z, parts[2]).Context(ctx).Do()
}

func (b *backend) attached(vm *compute.Instance, z, id string) *compute.AttachedDisk {
	suffix := "/projects/" + b.project + "/zones/" + z + "/disks/" + id
	for _, d := range vm.Disks {
		if strings.HasSuffix(d.Source, suffix) {
			return d
		}
	}
	return nil
}

func (b *backend) AttachDisk(ctx context.Context, z, id, node string) (string, error) {
	vm, err := b.instance(ctx, z, node)
	if err != nil {
		return "", err
	}
	dev := id
	if d := b.attached(vm, z, id); d != nil {
		dev = d.DeviceName
	} else {
		spec := &compute.AttachedDisk{Source: "projects/" + b.project + "/zones/" + z + "/disks/" + id, DeviceName: id, Type: "PERSISTENT", Mode: "READ_WRITE"}
		op, err := b.api.Instances.AttachDisk(b.project, z, vm.Name, spec).Context(ctx).Do()
		if err = b.wait(ctx, z, op, err); err != nil {
			return "", err
		}
	}
	return "/dev/disk/by-id/google-" + dev, nil
}

func (b *backend) DetachDisk(ctx context.Context, z, id, node string) error {
	vm, err := b.instance(ctx, z, node)
	if missing(err) {
		return nil
	}
	if err != nil {
		return err
	}
	d := b.attached(vm, z, id)
	if d == nil {
		return nil
	}
	op, err := b.api.Instances.DetachDisk(b.project, z, vm.Name, d.DeviceName).Context(ctx).Do()
	return b.wait(ctx, z, op, err)
}

func (b *backend) ExpandDisk(ctx context.Context, z, id string, size int64) (int64, error) {
	d, err := b.api.Disks.Get(b.project, z, id).Context(ctx).Do()
	if err != nil {
		return 0, err
	}
	if d.SizeGb >= size {
		return d.SizeGb, nil
	}
	op, err := b.api.Disks.Resize(b.project, z, id, &compute.DisksResizeRequest{SizeGb: size}).Context(ctx).Do()
	return size, b.wait(ctx, z, op, err)
}

func (b *backend) GetSnapshotByName(ctx context.Context, z, name string) (*cloud.Snapshot, error) {
	id := cloud.ResourceName(name)
	s, err := b.api.Snapshots.Get(b.project, id).Context(ctx).Do()
	if missing(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if s.Labels[cloud.CSINameTagKey] != id {
		return nil, fmt.Errorf("existing snapshot %s has different ownership", id)
	}
	t, err := time.Parse(time.RFC3339, s.CreationTimestamp)
	if err != nil {
		return nil, err
	}
	return &cloud.Snapshot{ID: id, SizeGiB: s.DiskSizeGb, SourceDiskID: path.Base(s.SourceDisk), CreationTime: t, ReadyToUse: s.Status == "READY"}, nil
}

func (b *backend) CreateSnapshot(ctx context.Context, z, disk, name string) (*cloud.Snapshot, error) {
	s, err := b.GetSnapshotByName(ctx, z, name)
	if err != nil {
		return nil, err
	}
	if s != nil {
		if s.SourceDiskID != disk {
			return nil, errors.New("snapshot source mismatch")
		}
		return s, nil
	}
	id := cloud.ResourceName(name)
	spec := &compute.Snapshot{Name: id, SourceDisk: "projects/" + b.project + "/zones/" + z + "/disks/" + disk, Labels: map[string]string{cloud.CSINameTagKey: id}}
	op, err := b.api.Snapshots.Insert(b.project, spec).Context(ctx).Do()
	if err = b.wait(ctx, "", op, err); err != nil {
		return nil, err
	}
	s, err = b.GetSnapshotByName(ctx, z, name)
	if err == nil && s == nil {
		return nil, errors.New("new snapshot not visible")
	}
	return s, err
}

func (b *backend) DeleteSnapshot(ctx context.Context, z, id string) error {
	op, err := b.api.Snapshots.Delete(b.project, id).Context(ctx).Do()
	if missing(err) {
		return nil
	}
	return b.wait(ctx, "", op, err)
}
