// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of Cilium

package metadata

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/stratus/csi-driver/pkg/cloud"
)

type azureProvider struct{}

func (*azureProvider) providerName() cloud.Provider { return cloud.Azure }

func azureCompute(ctx context.Context) (InstanceMetadata, error) {
	raw, err := httpGet(ctx, "http://169.254.169.254/metadata/instance/compute?api-version=2021-02-01", map[string]string{"Metadata": "true"})
	if err != nil {
		return InstanceMetadata{}, err
	}
	var m struct{ SubscriptionID, ResourceGroupName, Name, Location, Zone string }
	if err = json.Unmarshal([]byte(raw), &m); err != nil {
		return InstanceMetadata{}, err
	}
	if m.Name == "" || m.ResourceGroupName == "" || m.Location == "" || m.SubscriptionID == "" {
		return InstanceMetadata{}, fmt.Errorf("incomplete Azure compute metadata")
	}
	zone := strings.ToLower(m.Location)
	if m.Zone != "" {
		zone += "-" + m.Zone
	}
	return InstanceMetadata{InstanceID: m.SubscriptionID + "/" + m.ResourceGroupName + "/" + m.Name, Region: m.Location, Zone: zone}, nil
}

func (*azureProvider) detect(ctx context.Context) bool {
	_, err := azureCompute(ctx)
	return err == nil
}

func (*azureProvider) getInstanceMetadata(ctx context.Context) (InstanceMetadata, error) {
	return azureCompute(ctx)
}
