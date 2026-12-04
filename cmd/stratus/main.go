// Command stratus is the entrypoint for the Stratus multi-cloud CSI driver.
//
// It runs in one of two modes:
//
//	--mode=controller   Identity + Controller services (cloud SDK calls)
//	--mode=node         Identity + Node services (generic block mount)
//
// Both modes serve gRPC on --endpoint, behind the standard CSI sidecars.
package main

import (
	"context"
	"flag"
	"os"
	"os/signal"
	"syscall"

	"k8s.io/klog/v2"

	"github.com/stratus/csi-driver/pkg/cloud"
	// Register the cloud implementations. Importing for side effects wires each
	// provider into the cloud registry.
	_ "github.com/stratus/csi-driver/pkg/cloud/alibabacloud"
	_ "github.com/stratus/csi-driver/pkg/cloud/aws"
	_ "github.com/stratus/csi-driver/pkg/cloud/azure"
	_ "github.com/stratus/csi-driver/pkg/cloud/gcp"
	"github.com/stratus/csi-driver/pkg/cloud/metadata"
	_ "github.com/stratus/csi-driver/pkg/cloud/tencentcloud"
	"github.com/stratus/csi-driver/pkg/driver"
)

func main() {
	klog.InitFlags(nil)

	var (
		mode          = flag.String("mode", "node", "driver mode: controller | node")
		endpoint      = flag.String("endpoint", "unix:///csi/csi.sock", "CSI gRPC endpoint")
		nodeID        = flag.String("node-id", os.Getenv("NODE_ID"), "node id (cloud instance id); node mode, auto-detected if empty")
		cloudProvider = flag.String("cloud-provider", os.Getenv("CLOUD_PROVIDER"), "this node's cloud; node mode, auto-detected if empty")
		zone          = flag.String("zone", os.Getenv("ZONE"), "this node's AZ; node mode, auto-detected if empty")
	)
	flag.Parse()

	opts := driver.Options{
		Endpoint:      *endpoint,
		NodeID:        *nodeID,
		CloudProvider: *cloudProvider,
		Zone:          *zone,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var d *driver.Driver
	switch *mode {
	case "controller":
		d = driver.NewControllerDriver(opts, cloud.NewManager())
	case "node":
		// The node plugin learns its own cloud / instance id / AZ by probing the
		// cloud metadata service. Flags/env override detection when set.
		if opts.NodeID == "" || opts.CloudProvider == "" || opts.Zone == "" {
			meta, err := metadata.GetInstanceMetadata(ctx)
			if err != nil {
				klog.Fatalf("auto-detect cloud metadata: %v", err)
			}
			klog.Infof("detected cloud=%s instance=%s zone=%s region=%s", meta.CloudProvider, meta.InstanceID, meta.Zone, meta.Region)
			if opts.CloudProvider == "" {
				opts.CloudProvider = string(meta.CloudProvider)
			}
			if opts.NodeID == "" {
				opts.NodeID = meta.InstanceID
			}
			if opts.Zone == "" {
				opts.Zone = meta.Zone
			}
		}
		if opts.NodeID == "" {
			klog.Fatal("node id is empty after detection; set --node-id")
		}
		d = driver.NewNodeDriver(opts)
	default:
		klog.Fatalf("unknown --mode %q (want controller|node)", *mode)
	}

	klog.Infof("starting stratus CSI driver %s in %s mode", driver.Version, *mode)
	if err := d.Run(ctx); err != nil {
		klog.Fatalf("driver exited with error: %v", err)
	}
}
