// SPDX-License-Identifier: Apache-2.0
// Copyright Authors of Cilium

// Package metadata auto-detects which cloud the current node runs on by probing
// each cloud's instance metadata service, and returns the instance identity the
// Node plugin needs (cloud provider + instance id).
//
// Adapted from Cilium pkg/multicloud/metadata. Stratus uses the detectors for
// its supported disk providers and also reads the physical availability zone.
package metadata

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/stratus/csi-driver/pkg/cloud"
)

const (
	detectMaxRetries    = 3
	detectRetryInterval = 5 * time.Second
	httpTimeout         = 10 * time.Second
	maxBodyBytes        = 1 << 20 // 1 MiB
)

// ProviderUnknown is returned when no cloud could be detected.
const ProviderUnknown cloud.Provider = "unknown"

// InstanceMetadata holds the per-node cloud identity.
type InstanceMetadata struct {
	CloudProvider cloud.Provider
	InstanceID    string
	Region        string
	Zone          string // availability zone, e.g. ap-guangzhou-3 / us-east-1a
	VPCID         string
	SubnetID      string // eth0 subnet; vswitch-id for Alibaba
}

type cloudProvider interface {
	detect(ctx context.Context) bool
	getInstanceMetadata(ctx context.Context) (InstanceMetadata, error)
	providerName() cloud.Provider
}

var providers = []cloudProvider{
	&tencentProvider{},
	&alibabaProvider{},
	&awsProvider{},
	&gcpProvider{},
	&azureProvider{},
}

// GetInstanceMetadata detects the cloud provider and returns instance metadata.
// Each provider is retried up to detectMaxRetries times with detectRetryInterval
// between attempts.
func GetInstanceMetadata(ctx context.Context) (InstanceMetadata, error) {
	for _, p := range providers {
		for attempt := 1; attempt <= detectMaxRetries; attempt++ {
			if p.detect(ctx) {
				meta, err := p.getInstanceMetadata(ctx)
				if err != nil {
					return InstanceMetadata{}, fmt.Errorf("get metadata for %s: %w", p.providerName(), err)
				}
				meta.CloudProvider = p.providerName()
				return meta, nil
			}
			if attempt < detectMaxRetries {
				select {
				case <-ctx.Done():
					return InstanceMetadata{CloudProvider: ProviderUnknown}, ctx.Err()
				case <-time.After(detectRetryInterval):
				}
			}
		}
	}
	return InstanceMetadata{CloudProvider: ProviderUnknown}, fmt.Errorf("unable to detect cloud provider")
}

var httpClient = &http.Client{Timeout: httpTimeout}

func httpGet(ctx context.Context, url string, headers map[string]string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return "", err
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("unexpected status %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes))
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(body)), nil
}

func httpHead(ctx context.Context, url string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	return resp, nil
}
