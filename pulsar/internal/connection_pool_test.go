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

package internal

import (
	"net/url"
	"testing"
	"time"

	"github.com/apache/pulsar-client-go/pulsar/auth"
	"github.com/apache/pulsar-client-go/pulsar/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConnectionPoolGetConnectionAfterClose(t *testing.T) {
	pool := NewConnectionPool(nil, auth.NewAuthDisabled(), time.Second, time.Minute, 1,
		log.DefaultNopLogger(), NewMetricsProvider(4, nil, prometheus.NewRegistry()), "", time.Minute)
	pool.Close()

	addr, err := url.Parse("pulsar://localhost:6650")
	require.NoError(t, err)
	cnx, err := pool.GetConnection(addr, addr, 0)
	assert.ErrorIs(t, err, ErrConnectionPoolClosed)
	assert.Nil(t, cnx)
	assert.Empty(t, pool.GetConnections())

	// Closing again is a no-op.
	pool.Close()
}
