// Package driver implements the three CSI services (Identity, Controller, Node)
// that make up the Stratus multi-cloud CSI driver.
//
// Controller is where the cloud branching lives: CreateVolume reads the selected
// node's topology, picks a cloud, and delegates to pkg/cloud. Node is generic
// block-device staging/mounting and is cloud-agnostic.
package driver

import (
	"context"
	"fmt"
	"net"
	"os"
	"strings"
	"sync"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"google.golang.org/grpc"
	"k8s.io/klog/v2"

	"github.com/stratus/csi-driver/pkg/cloud"
)

// DriverName is the CSI driver name; it must match the CSIDriver object and the
// StorageClass provisioner field.
const DriverName = "stratus.csi.k8s.io"

// Version is reported by Identity.GetPluginInfo; overridden at build time.
var Version = "dev"

// Options configures a Driver.
type Options struct {
	// Endpoint is the gRPC listen address, e.g. unix:///csi/csi.sock.
	Endpoint string
	// NodeID identifies this node to the controller; it is the cloud instance id
	// used for attach/detach. Node mode only.
	NodeID string
	// CloudProvider is this node's cloud (Node mode), reported in topology.
	CloudProvider string
	// Zone is this node's availability zone (Node mode), reported in topology so
	// the controller places the disk in the same AZ.
	Zone string
}

// Driver wires the gRPC server and the enabled CSI services.
type Driver struct {
	opts Options
	srv  *grpc.Server

	identity   csi.IdentityServer
	controller csi.ControllerServer
	node       csi.NodeServer
}

// NewControllerDriver builds a Driver running Identity + Controller. The cloud
// Manager dispatches to per-cloud SDKs.
func NewControllerDriver(opts Options, mgr *cloud.Manager) *Driver {
	return &Driver{
		opts:       opts,
		identity:   &identityServer{},
		controller: newControllerServer(mgr),
	}
}

// NewNodeDriver builds a Driver running Identity + Node.
func NewNodeDriver(opts Options) *Driver {
	return &Driver{
		opts:     opts,
		identity: &identityServer{},
		node:     newNodeServer(opts),
	}
}

// Run starts the gRPC server and blocks until ctx is cancelled.
func (d *Driver) Run(ctx context.Context) error {
	network, addr, err := parseEndpoint(d.opts.Endpoint)
	if err != nil {
		return err
	}
	if network == "unix" {
		if err := os.Remove(addr); err != nil && !os.IsNotExist(err) {
			return fmt.Errorf("remove stale socket %s: %w", addr, err)
		}
	}

	lis, err := net.Listen(network, addr)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", d.opts.Endpoint, err)
	}

	d.srv = grpc.NewServer(grpc.UnaryInterceptor(logInterceptor))
	csi.RegisterIdentityServer(d.srv, d.identity)
	if d.controller != nil {
		csi.RegisterControllerServer(d.srv, d.controller)
	}
	if d.node != nil {
		csi.RegisterNodeServer(d.srv, d.node)
	}

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		<-ctx.Done()
		klog.Info("shutting down gRPC server")
		d.srv.GracefulStop()
	}()

	klog.Infof("listening on %s", d.opts.Endpoint)
	if err := d.srv.Serve(lis); err != nil {
		return err
	}
	wg.Wait()
	return nil
}

func parseEndpoint(ep string) (network, addr string, err error) {
	if strings.HasPrefix(strings.ToLower(ep), "unix://") {
		return "unix", ep[len("unix://"):], nil
	}
	if strings.HasPrefix(strings.ToLower(ep), "tcp://") {
		return "tcp", ep[len("tcp://"):], nil
	}
	return "", "", fmt.Errorf("invalid endpoint %q, want unix:// or tcp://", ep)
}

func logInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	klog.V(4).Infof("gRPC call %s", info.FullMethod)
	resp, err := handler(ctx, req)
	if err != nil {
		klog.Errorf("gRPC %s failed: %v", info.FullMethod, err)
	}
	return resp, err
}
