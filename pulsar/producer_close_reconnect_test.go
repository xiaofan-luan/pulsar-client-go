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
	"sync"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/internal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// blockingLookupRPCClient makes the next topic lookup wait, after it got its result, until release is closed.
type blockingLookupRPCClient struct {
	internal.RPCClient
	once    sync.Once
	started chan struct{}
	release chan struct{}
}

func (c *blockingLookupRPCClient) LookupService(url string) (internal.LookupService, error) {
	ls, err := c.RPCClient.LookupService(url)
	if err != nil {
		return nil, err
	}
	return &blockingLookupService{LookupService: ls, rpc: c}, nil
}

type blockingLookupService struct {
	internal.LookupService
	rpc *blockingLookupRPCClient
}

func (s *blockingLookupService) Lookup(topic string) (*internal.LookupResult, error) {
	lr, err := s.LookupService.Lookup(topic)
	s.rpc.once.Do(func() {
		close(s.rpc.started)
		<-s.rpc.release
	})
	return lr, err
}

// TestProducerClosedDuringReconnect closes an exclusive producer while its reconnection is between the
// topic lookup and getting a connection. The reconnection must not leave the producer registered on the
// broker, otherwise no other exclusive producer can be created on the topic.
func TestProducerClosedDuringReconnect(t *testing.T) {
	t.Run("client closed", func(t *testing.T) {
		testProducerClosedDuringReconnect(t, true, internal.ErrConnectionPoolClosed)
	})
	t.Run("client open", func(t *testing.T) {
		testProducerClosedDuringReconnect(t, false, ErrProducerClosed)
	})
}

func testProducerClosedDuringReconnect(t *testing.T, closeClient bool, wantReconnectErr error) {
	topic := newTopicName()

	cli, err := NewClient(ClientOptions{URL: serviceURL})
	require.NoError(t, err)
	defer cli.Close()

	p, err := cli.CreateProducer(ProducerOptions{
		Topic:              topic,
		ProducerAccessMode: ProducerAccessModeExclusive,
	})
	require.NoError(t, err)
	pp := p.(*producer).getProducer(0).(*partitionProducer)

	rpc := &blockingLookupRPCClient{
		RPCClient: cli.(*client).rpcClient,
		started:   make(chan struct{}),
		release:   make(chan struct{}),
	}
	cli.(*client).rpcClient = rpc

	// Run a reconnection as reconnectToBroker does, and stop it after the lookup.
	reconnectErr := make(chan error, 1)
	go func() {
		reconnectErr <- pp.grabCnx("")
	}()
	select {
	case <-rpc.started:
	case <-time.After(10 * time.Second):
		t.Fatal("the reconnection did not reach the lookup")
	}

	p.Close()
	if closeClient {
		cli.Close()
	}
	close(rpc.release)

	select {
	case err := <-reconnectErr:
		assert.ErrorIs(t, err, wantReconnectErr)
	case <-time.After(30 * time.Second):
		t.Fatal("the reconnection did not finish")
	}

	other, err := NewClient(ClientOptions{URL: serviceURL})
	require.NoError(t, err)
	defer other.Close()
	p2, err := other.CreateProducer(ProducerOptions{
		Topic:              topic,
		ProducerAccessMode: ProducerAccessModeExclusive,
	})
	require.NoError(t, err, "the closed producer is still registered on the broker")
	p2.Close()
}
