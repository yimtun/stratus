// Package azure provisions Azure managed data disks.
package azure

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/runtime"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/to"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	arm "github.com/Azure/azure-sdk-for-go/sdk/resourcemanager/compute/armcompute/v7"
	"github.com/stratus/csi-driver/pkg/cloud"
)

type backend struct {
	sub, group string
	disks      *arm.DisksClient
	snapshots  *arm.SnapshotsClient
	vms        *arm.VirtualMachinesClient
}

func init() { cloud.Register(cloud.Azure, newBackend) }

func newBackend() (cloud.Cloud, error) {
	var cfg struct{ TenantID, ClientID, ClientSecret, SubscriptionID string }
	group := os.Getenv("AZURE_RESOURCE_GROUP")
	if json.Unmarshal([]byte(os.Getenv("AZURE_CREDENTIALS_JSON")), &cfg) != nil || group == "" || cfg.SubscriptionID == "" || cfg.ClientID == "" || cfg.TenantID == "" || cfg.ClientSecret == "" {
		return nil, errors.New("missing Azure service principal, subscription or resource group")
	}
	cred, err := azidentity.NewClientSecretCredential(cfg.TenantID, cfg.ClientID, cfg.ClientSecret, nil)
	if err != nil {
		return nil, err
	}
	factory, err := arm.NewClientFactory(cfg.SubscriptionID, cred, nil)
	if err != nil {
		return nil, err
	}
	return &backend{cfg.SubscriptionID, group, factory.NewDisksClient(), factory.NewSnapshotsClient(), factory.NewVirtualMachinesClient()}, nil
}

func (*backend) Provider() cloud.Provider { return cloud.Azure }

func value[T any](p *T) (v T) {
	if p != nil {
		return *p
	}
	return v
}

func missing(err error) bool {
	var e *azcore.ResponseError
	return errors.As(err, &e) && e.StatusCode == 404
}

func wait[T any](ctx context.Context, p *runtime.Poller[T], err error) error {
	if err != nil {
		return err
	}
	_, err = p.PollUntilDone(ctx, &runtime.PollUntilDoneOptions{Frequency: 2 * time.Second})
	return err
}

func (b *backend) resource(kind, id string) string {
	return "/subscriptions/" + b.sub + "/resourceGroups/" + b.group + "/providers/Microsoft.Compute/" + kind + "/" + id
}

func diskZone(loc *string, zones []*string) string {
	z := strings.ToLower(value(loc))
	if len(zones) > 0 {
		z += "-" + value(zones[0])
	}
	return z
}

func (b *backend) get(ctx context.Context, id string) (*arm.Disk, error) {
	r, err := b.disks.Get(ctx, b.group, id, nil)
	if missing(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &r.Disk, nil
}

func diskInfo(d *arm.Disk, z, id string) (*cloud.Disk, error) {
	if value(d.Tags[cloud.CSINameTagKey]) != id || diskZone(d.Location, d.Zones) != z {
		return nil, fmt.Errorf("disk %s ownership or topology mismatch", id)
	}
	if d.Properties == nil || value(d.Properties.ProvisioningState) != "Succeeded" {
		return nil, fmt.Errorf("disk %s provisioning incomplete", id)
	}
	return &cloud.Disk{ID: id, Zone: z, SizeGiB: int64(value(d.Properties.DiskSizeGB))}, nil
}

func (b *backend) GetDiskByName(ctx context.Context, z, name string) (*cloud.Disk, error) {
	id := cloud.ResourceName(name)
	d, err := b.get(ctx, id)
	if err != nil || d == nil {
		return nil, err
	}
	return diskInfo(d, z, id)
}

func (b *backend) CreateDisk(ctx context.Context, r *cloud.CreateDiskRequest) (*cloud.Disk, error) {
	if r.SizeGiB < 1 || r.SizeGiB > 32767 {
		return nil, errors.New("Azure disk capacity must be 1–32767 GiB")
	}
	sku := arm.DiskStorageAccountTypes(r.DiskType)
	if sku == "" {
		sku = arm.DiskStorageAccountTypesStandardSSDLRS
	}
	if sku != arm.DiskStorageAccountTypesStandardSSDLRS {
		return nil, fmt.Errorf("unsupported Azure disk type %q", sku)
	}
	loc, zone, zonal := strings.Cut(r.Zone, "-")
	id := cloud.ResourceName(r.Name)
	creation := &arm.CreationData{CreateOption: to.Ptr(arm.DiskCreateOptionEmpty)}
	if r.SnapshotID != "" {
		creation.CreateOption = to.Ptr(arm.DiskCreateOptionCopy)
		creation.SourceResourceID = to.Ptr(b.resource("snapshots", r.SnapshotID))
	}
	d, err := b.get(ctx, id)
	if err != nil {
		return nil, err
	}
	if d == nil {
		spec := arm.Disk{Location: &loc, Tags: map[string]*string{cloud.CSINameTagKey: &id}, SKU: &arm.DiskSKU{Name: &sku}, Properties: &arm.DiskProperties{CreationData: creation, DiskSizeGB: to.Ptr(int32(r.SizeGiB))}}
		if zonal {
			spec.Zones = []*string{&zone}
		}
		p, err := b.disks.BeginCreateOrUpdate(ctx, b.group, id, spec, nil)
		if err = wait(ctx, p, err); err != nil {
			return nil, err
		}
		d, err = b.get(ctx, id)
		if err != nil {
			return nil, err
		}
		if d == nil {
			return nil, errors.New("new Azure disk not visible")
		}
	}
	info, err := diskInfo(d, r.Zone, id)
	if err != nil {
		return nil, err
	}
	if d.SKU == nil || value(d.SKU.Name) != sku || info.SizeGiB < r.SizeGiB || d.Properties.CreationData == nil || !strings.EqualFold(value(d.Properties.CreationData.SourceResourceID), value(creation.SourceResourceID)) {
		return nil, fmt.Errorf("existing disk %s incompatible with request", id)
	}
	return info, nil
}

func (b *backend) DeleteDisk(ctx context.Context, z, id string) error {
	p, e := b.disks.BeginDelete(ctx, b.group, id, nil)
	e = wait(ctx, p, e)
	if missing(e) {
		return nil
	}
	return e
}

func (b *backend) ExpandDisk(ctx context.Context, z, id string, size int64) (int64, error) {
	d, e := b.get(ctx, id)
	if e != nil {
		return 0, e
	}
	if d == nil {
		return 0, errors.New("Azure disk missing")
	}
	info, e := diskInfo(d, z, id)
	if e != nil {
		return 0, e
	}
	if info.SizeGiB >= size {
		return info.SizeGiB, nil
	}
	if size > 32767 {
		return 0, errors.New("Azure disk too large")
	}
	p, e := b.disks.BeginUpdate(ctx, b.group, id, arm.DiskUpdate{Properties: &arm.DiskUpdateProperties{DiskSizeGB: to.Ptr(int32(size))}}, nil)
	return size, wait(ctx, p, e)
}

func (b *backend) lun(ctx context.Context, group, name, z, id string) (*int32, error) {
	v, e := b.vms.Get(ctx, group, name, nil)
	if e != nil {
		return nil, e
	}
	if diskZone(v.Location, v.Zones) != z {
		return nil, errors.New("VM and disk topology differ")
	}
	if v.Properties == nil || v.Properties.StorageProfile == nil {
		return nil, errors.New("VM storage profile missing")
	}
	for _, d := range v.Properties.StorageProfile.DataDisks {
		if d != nil && d.ManagedDisk != nil && strings.EqualFold(value(d.ManagedDisk.ID), id) {
			if d.Lun == nil {
				return nil, errors.New("attached disk has no LUN")
			}
			return d.Lun, nil
		}
	}
	return nil, nil
}

func (b *backend) attachment(ctx context.Context, z, disk, node string, attach bool) (string, error) {
	parts := strings.Split(node, "/")
	if len(parts) != 3 || !strings.EqualFold(parts[0], b.sub) {
		return "", errors.New("invalid Azure node identity")
	}
	id := b.resource("disks", disk)
	lun, e := b.lun(ctx, parts[1], parts[2], z, id)
	if !attach && missing(e) {
		return "", nil
	}
	if e != nil {
		return "", e
	}
	if attach != (lun != nil) {
		var request arm.AttachDetachDataDisksRequest
		if attach {
			request.DataDisksToAttach = []*arm.DataDisksToAttach{{DiskID: &id}}
		} else {
			request.DataDisksToDetach = []*arm.DataDisksToDetach{{DiskID: &id}}
		}
		p, e := b.vms.BeginAttachDetachDataDisks(ctx, parts[1], parts[2], request, nil)
		if e = wait(ctx, p, e); e != nil {
			return "", e
		}
		if attach {
			lun, e = b.lun(ctx, parts[1], parts[2], z, id)
			if e != nil {
				return "", e
			}
			if lun == nil {
				return "", errors.New("attached Azure disk not visible")
			}
		}
	}
	if attach {
		return fmt.Sprintf("/dev/disk/azure/scsi1/lun%d", *lun), nil
	}
	return "", nil
}

func (b *backend) AttachDisk(ctx context.Context, z, id, node string) (string, error) {
	return b.attachment(ctx, z, id, node, true)
}

func (b *backend) DetachDisk(ctx context.Context, z, id, node string) error {
	_, e := b.attachment(ctx, z, id, node, false)
	return e
}

func (b *backend) GetSnapshotByName(ctx context.Context, z, name string) (*cloud.Snapshot, error) {
	id := cloud.ResourceName(name)
	r, e := b.snapshots.Get(ctx, b.group, id, nil)
	if missing(e) {
		return nil, nil
	}
	if e != nil {
		return nil, e
	}
	p := r.Properties
	if value(r.Tags[cloud.CSINameTagKey]) != id || p == nil || p.CreationData == nil {
		return nil, errors.New("snapshot ownership or properties mismatch")
	}
	return &cloud.Snapshot{ID: id, SourceDiskID: path.Base(value(p.CreationData.SourceResourceID)), SizeGiB: int64(value(p.DiskSizeGB)), CreationTime: value(p.TimeCreated), ReadyToUse: value(p.ProvisioningState) == "Succeeded"}, nil
}

func (b *backend) CreateSnapshot(ctx context.Context, z, disk, name string) (*cloud.Snapshot, error) {
	s, e := b.GetSnapshotByName(ctx, z, name)
	if e != nil {
		return nil, e
	}
	if s != nil {
		if s.SourceDiskID != disk {
			return nil, errors.New("snapshot source mismatch")
		}
		return s, nil
	}
	id := cloud.ResourceName(name)
	loc, _, _ := strings.Cut(z, "-")
	spec := arm.Snapshot{Location: &loc, Tags: map[string]*string{cloud.CSINameTagKey: &id}, Properties: &arm.SnapshotProperties{CreationData: &arm.CreationData{CreateOption: to.Ptr(arm.DiskCreateOptionCopy), SourceResourceID: to.Ptr(b.resource("disks", disk))}}}
	p, e := b.snapshots.BeginCreateOrUpdate(ctx, b.group, id, spec, nil)
	if e = wait(ctx, p, e); e != nil {
		return nil, e
	}
	s, e = b.GetSnapshotByName(ctx, z, name)
	if e == nil && s == nil {
		return nil, errors.New("new Azure snapshot not visible")
	}
	return s, e
}

func (b *backend) DeleteSnapshot(ctx context.Context, z, id string) error {
	p, e := b.snapshots.BeginDelete(ctx, b.group, id, nil)
	e = wait(ctx, p, e)
	if missing(e) {
		return nil
	}
	return e
}
