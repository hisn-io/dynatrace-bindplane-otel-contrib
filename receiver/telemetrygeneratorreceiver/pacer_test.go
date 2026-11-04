// Copyright Dynatrace LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package telemetrygeneratorreceiver

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/receiver/receivertest"
)

func TestPacerEmitsConfiguredRate(t *testing.T) {
	for _, rate := range []int{1, 7, 1000, 10000, 100000} {
		start := time.Unix(0, 0)
		p := newPacer(rate, start)
		var total int64
		// Ten seconds of on-time wakes.
		for now := start; now.Before(start.Add(10 * time.Second)); now = now.Add(pacerInterval) {
			total += p.due(now)
		}
		total += p.due(start.Add(10 * time.Second))
		require.Equal(t, int64(rate)*10, total, "rate %d", rate)
	}
}

func TestTickInterval(t *testing.T) {
	for rate, want := range map[int]time.Duration{
		1:      time.Second,
		7:      time.Second / 7,
		100:    10 * time.Millisecond,
		101:    pacerInterval,
		10000:  pacerInterval,
		100000: pacerInterval,
	} {
		require.Equal(t, want, tickInterval(rate), "rate %d", rate)
	}
}

// TestPacerOnePayloadPerTickAtLowRates checks that, when the loop wakes
// once per payload period (rates up to 100/s), every wake is due exactly
// one payload, as with the per-payload ticker it replaces.
func TestPacerOnePayloadPerTickAtLowRates(t *testing.T) {
	for _, rate := range []int{1, 7, 100} {
		start := time.Unix(0, 0)
		p := newPacer(rate, start)
		interval := tickInterval(rate)
		// Wakes land slightly after their period, as a real ticker's do.
		for k := 1; k <= 3*rate; k++ {
			now := start.Add(time.Duration(k)*interval + 50*time.Microsecond)
			require.Equal(t, int64(1), p.due(now), "rate %d wake %d", rate, k)
		}
	}
}

func TestPacerLowRateDoesNotEmitEarly(t *testing.T) {
	start := time.Unix(0, 0)
	p := newPacer(1, start)
	require.Zero(t, p.due(start))
	require.Zero(t, p.due(start.Add(999*time.Millisecond)))
	require.Equal(t, int64(1), p.due(start.Add(time.Second)))
	require.Zero(t, p.due(start.Add(1500*time.Millisecond)))
}

func TestPacerLateWakeCatchesUp(t *testing.T) {
	start := time.Unix(0, 0)
	p := newPacer(10000, start)
	// A 50 ms late wake is within the 100 ms backlog: every payload is owed.
	require.Equal(t, int64(500), p.due(start.Add(50*time.Millisecond)))
	require.Equal(t, int64(100), p.due(start.Add(60*time.Millisecond)))
}

func TestPacerStallIsNotFollowedByBurst(t *testing.T) {
	start := time.Unix(0, 0)
	p := newPacer(10000, start)
	// A 5 s stall owes 50,000 payloads; only 100 ms worth may be emitted.
	require.Equal(t, int64(1000), p.due(start.Add(5*time.Second)))
	// The forgiven debt does not come back on the next wake.
	require.Equal(t, int64(100), p.due(start.Add(5*time.Second+pacerInterval)))
}

func TestPacerBacklogIsAtLeastOne(t *testing.T) {
	start := time.Unix(0, 0)
	p := newPacer(1, start)
	require.Equal(t, int64(1), p.maxBacklog)
	require.Equal(t, int64(1), p.due(start.Add(time.Hour)))
}

type countingLogsConsumer struct{ payloads atomic.Int64 }

func (c *countingLogsConsumer) Capabilities() consumer.Capabilities { return consumer.Capabilities{} }

func (c *countingLogsConsumer) ConsumeLogs(context.Context, plog.Logs) error {
	c.payloads.Add(1)
	return nil
}

// TestReceiverExceedsTimerResolution guards against pacing that is
// bounded by timer resolution: with the old time.Second/rate ticker
// this test emitted 1,045 payloads in its one second at 5000/s. The
// threshold is loose so a slow CI runner does not make the test flaky.
func TestReceiverExceedsTimerResolution(t *testing.T) {
	if testing.Short() {
		t.Skip("wall-clock test")
	}
	const rate = 5000
	cfg := &Config{
		PayloadsPerSecond: rate,
		Generators:        []GeneratorConfig{{Type: generatorTypeLogs}},
	}
	sink := &countingLogsConsumer{}
	f := NewFactory()
	r, err := f.CreateLogs(context.Background(), receivertest.NewNopSettings(f.Type()), cfg, sink)
	require.NoError(t, err)
	require.NoError(t, r.Start(context.Background(), componenttest.NewNopHost()))

	time.Sleep(time.Second)
	require.NoError(t, r.Shutdown(context.Background()))

	got := sink.payloads.Load()
	require.Greater(t, got, int64(rate/2), "emitted %d payloads in 1s at payloads_per_second %d", got, rate)
	// Pacing still holds the rate: well under 2x the configured rate.
	require.Less(t, got, int64(rate*2))
}
