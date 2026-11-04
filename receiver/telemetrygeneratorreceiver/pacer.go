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

package telemetrygeneratorreceiver //import "github.com/dynatrace/dynatrace-bindplane-otel-contrib/receiver/telemetrygeneratorreceiver"

import (
	"math"
	"time"
)

const (
	// pacerInterval is the longest the producer loop sleeps between
	// emitting the payloads that have come due. A ticker at
	// time.Second/rate is not used above 100 payloads/s: a ticker drops
	// ticks its receiver is not ready for, and with sub-millisecond
	// periods a bare ticker was measured delivering 700-1,400 ticks/s
	// whatever the configured rate (Linux, Go 1.27), so higher rates
	// were silently capped.
	pacerInterval = 10 * time.Millisecond

	// pacerMaxBacklog bounds how far behind schedule the pacer may fall
	// before it forgives the debt. Without it, a stall (slow consumer,
	// GC pause, suspended VM) would be followed by a burst of every
	// missed payload at once.
	pacerMaxBacklog = 100 * time.Millisecond
)

// tickInterval is how often the producer loop wakes for a given rate:
// once per payload up to 100 payloads/s, as before the pacer existed,
// and every pacerInterval above that, emitting the payloads due since
// the last wake together.
func tickInterval(rate int) time.Duration {
	if perPayload := time.Second / time.Duration(rate); perPayload >= pacerInterval {
		return perPayload
	}
	return pacerInterval
}

// pacer computes how many payloads are due at a given time so that,
// averaged over time, exactly rate payloads per second are emitted.
type pacer struct {
	rate       float64
	start      time.Time
	sent       int64
	maxBacklog int64
}

func newPacer(rate int, start time.Time) *pacer {
	maxBacklog := int64(float64(rate) * pacerMaxBacklog.Seconds())
	if maxBacklog < 1 {
		maxBacklog = 1
	}
	return &pacer{
		rate:       float64(rate),
		start:      start,
		maxBacklog: maxBacklog,
	}
}

// due returns the number of payloads to emit now and records them as
// sent. If the caller has fallen more than maxBacklog payloads behind,
// the excess is dropped rather than emitted as a burst.
func (p *pacer) due(now time.Time) int64 {
	owed := int64(math.Floor(now.Sub(p.start).Seconds() * p.rate))
	n := owed - p.sent
	if n <= 0 {
		return 0
	}
	if n > p.maxBacklog {
		n = p.maxBacklog
	}
	// Everything owed up to now is settled: n is emitted and any excess
	// beyond maxBacklog is forgiven.
	p.sent = owed
	return n
}
