// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of Cilium

package metadata

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	"github.com/stratus/csi-driver/pkg/cloud"
)

const googleMetadata = "http://metadata.google.internal/computeMetadata/v1/"

type gcpProvider struct{}

func (*gcpProvider) providerName() cloud.Provider { return cloud.GCP }

func gcpGet(ctx context.Context, key string) (string, error) {
	return httpGet(ctx, googleMetadata+key, map[string]string{"Metadata-Flavor": "Google"})
}

func (*gcpProvider) detect(ctx context.Context) bool {
	id, err := gcpGet(ctx, "instance/id")
	if err != nil {
		return false
	}
	_, err = strconv.ParseUint(id, 10, 64)
	return err == nil
}

func (*gcpProvider) getInstanceMetadata(ctx context.Context) (InstanceMetadata, error) {
	project, err := gcpGet(ctx, "project/project-id")
	if err != nil {
		return InstanceMetadata{}, err
	}
	name, err := gcpGet(ctx, "instance/name")
	if err != nil {
		return InstanceMetadata{}, err
	}
	raw, err := gcpGet(ctx, "instance/zone")
	if err != nil {
		return InstanceMetadata{}, err
	}
	_, zone, ok := strings.Cut(raw, "/zones/")
	if !ok || zone == "" || name == "" || project == "" {
		return InstanceMetadata{}, fmt.Errorf("incomplete GCE instance metadata")
	}
	return InstanceMetadata{InstanceID: project + "/" + zone + "/" + name, Zone: zone}, nil
}
