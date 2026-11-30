// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package pulsar

import (
	"testing"

	pb "github.com/apache/pulsar-client-go/pulsar/internal/pulsar_proto"
	"github.com/stretchr/testify/assert"
)

type producerAccessModeConnection struct {
	dummyConnection
	serverVersion string
	proxied       bool
}

func (c producerAccessModeConnection) GetServerVersion() string {
	return c.serverVersion
}

func (c producerAccessModeConnection) IsProxied() bool {
	return c.proxied
}

func TestProducerAccessModeForConnection(t *testing.T) {
	epoch := uint64(42)
	zeroEpoch := uint64(0)
	tests := []struct {
		name          string
		mode          ProducerAccessMode
		serverVersion string
		proxied       bool
		topicEpoch    *uint64
		want          ProducerAccessMode
	}{
		{
			name: "shared unchanged", mode: ProducerAccessModeShared,
			proxied: true, topicEpoch: &epoch, want: ProducerAccessModeShared,
		},
		{
			name: "exclusive unchanged", mode: ProducerAccessModeExclusive,
			serverVersion: "Pulsar Server3.0.7", want: ProducerAccessModeExclusive,
		},
		{
			name: "wait for exclusive unchanged", mode: ProducerAccessModeWaitForExclusive,
			proxied: true, topicEpoch: &epoch, want: ProducerAccessModeWaitForExclusive,
		},
		{
			name: "old broker", mode: ProducerAccessModeExclusiveWithFencing,
			serverVersion: "Pulsar Server2.8.2", want: ProducerAccessModeExclusive,
		},
		{
			name: "last unsupported minor", mode: ProducerAccessModeExclusiveWithFencing,
			serverVersion: "Pulsar Server2.10.5", want: ProducerAccessModeExclusive,
		},
		{
			name: "first supported version", mode: ProducerAccessModeExclusiveWithFencing,
			serverVersion: "Pulsar Server2.11.0", want: ProducerAccessModeExclusiveWithFencing,
		},
		{
			name: "modern broker", mode: ProducerAccessModeExclusiveWithFencing,
			serverVersion: "Pulsar Server3.0.7", want: ProducerAccessModeExclusiveWithFencing,
		},
		{
			name: "build metadata", mode: ProducerAccessModeExclusiveWithFencing,
			serverVersion: "Pulsar Server2.11.0+build.1", want: ProducerAccessModeExclusiveWithFencing,
		},
		{
			name: "threshold prerelease", mode: ProducerAccessModeExclusiveWithFencing,
			serverVersion: "Pulsar Server2.11.0-rc.1", want: ProducerAccessModeExclusive,
		},
		{
			name: "later prerelease", mode: ProducerAccessModeExclusiveWithFencing,
			serverVersion: "Pulsar Server3.0.7-SNAPSHOT", want: ProducerAccessModeExclusiveWithFencing,
		},
		{
			name: "missing version", mode: ProducerAccessModeExclusiveWithFencing,
			want: ProducerAccessModeExclusive,
		},
		{
			name: "unknown version", mode: ProducerAccessModeExclusiveWithFencing,
			serverVersion: "unknown", want: ProducerAccessModeExclusive,
		},
		{
			name: "missing official prefix", mode: ProducerAccessModeExclusiveWithFencing,
			serverVersion: "3.0.7", want: ProducerAccessModeExclusive,
		},
		{
			name: "unrecognized version format", mode: ProducerAccessModeExclusiveWithFencing,
			serverVersion: "Pulsar Server v3.0.7", want: ProducerAccessModeExclusive,
		},
		{
			name: "abbreviated major", mode: ProducerAccessModeExclusiveWithFencing,
			serverVersion: "Pulsar Server3", want: ProducerAccessModeExclusive,
		},
		{
			name: "abbreviated minor", mode: ProducerAccessModeExclusiveWithFencing,
			serverVersion: "Pulsar Server3.0", want: ProducerAccessModeExclusive,
		},
		{
			name: "malformed version", mode: ProducerAccessModeExclusiveWithFencing,
			serverVersion: "Pulsar Server3.0.7.1", want: ProducerAccessModeExclusive,
		},
		{
			name: "modern proxy", mode: ProducerAccessModeExclusiveWithFencing,
			serverVersion: "Pulsar Server3.0.7", proxied: true, want: ProducerAccessModeExclusive,
		},
		{
			name: "reconnect", mode: ProducerAccessModeExclusiveWithFencing,
			serverVersion: "Pulsar Server3.0.7", topicEpoch: &epoch, want: ProducerAccessModeExclusive,
		},
		{
			name: "reconnect after fallback", mode: ProducerAccessModeExclusiveWithFencing,
			serverVersion: "Pulsar Server3.0.7", topicEpoch: &zeroEpoch, want: ProducerAccessModeExclusive,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			producer := &partitionProducer{
				options:    &ProducerOptions{ProducerAccessMode: tt.mode},
				topicEpoch: tt.topicEpoch,
			}
			cnx := producerAccessModeConnection{serverVersion: tt.serverVersion, proxied: tt.proxied}
			assert.Equal(t, tt.want, producer.producerAccessModeForConnection(cnx))
		})
	}
}

func TestToProtoProducerAccessMode(t *testing.T) {
	tests := []struct {
		mode ProducerAccessMode
		want pb.ProducerAccessMode
	}{
		{ProducerAccessModeShared, pb.ProducerAccessMode_Shared},
		{ProducerAccessModeExclusive, pb.ProducerAccessMode_Exclusive},
		{ProducerAccessModeWaitForExclusive, pb.ProducerAccessMode_WaitForExclusive},
		{ProducerAccessModeExclusiveWithFencing, pb.ProducerAccessMode_ExclusiveWithFencing},
		{ProducerAccessMode(-1), pb.ProducerAccessMode_Shared},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, toProtoProducerAccessMode(tt.mode))
	}
}
