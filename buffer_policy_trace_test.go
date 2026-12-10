//go:build research

package sokv

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"math/rand/v2"
	"testing"
)

// Replay the exact same generated page trace through the production replacement
// code without I/O or scheduler effects. This tests policy, not DB throughput.
func TestBufferPolicyTrace(t *testing.T) {
	const workers, perWorker = 8, 16384
	for _, workload := range []string{"HotScan", "HotShift", "IndependentScan", "StaggeredShift"} {
		keys := make([][]int, workers)
		for own := range workers {
			keys[own] = make([]int, perWorker)
			rng := rand.New(rand.NewPCG(uint64(own+1), 117))
			for n := range perWorker {
				keys[own][n] = fixedPageKey(workload, own, n, 1024, rng)
			}
		}
		var trace []byte
		for n := range perWorker {
			for own := range workers {
				trace = binary.LittleEndian.AppendUint16(trace, uint16(keys[own][n]))
			}
		}
		hash := sha256.Sum256(trace)
		for _, capacity := range []int{96, 128, 256} {
			for _, policy := range bufferPolicies {
				m := &bufferPoolManager{capacity: capacity, policy: policy}
				p := &bufferPool{bufferPoolManager: m, capacity: capacity, frames: make(map[uint64]*frame)}
				access := func(id uint64) bool {
					if f := p.frames[id]; f != nil {
						f.touch()
						return false
					}
					if len(m.frames) == capacity {
						f := policyTestVictim(t, m, nil)
						if f == nil {
							t.Fatal("all-clean replay had no victim")
						}
						m.recordEvictionLocked(f, nil)
						m.removeLocked(f)
					}
					policyTestFrame(m, p, id)
					return true
				}
				for id := range 1024 {
					access(uint64(id))
				}
				for range 64 {
					for id := range 96 {
						access(uint64(id))
					}
				}
				var phaseMisses [4]int
				var earlyHotMisses, earlyHotReads int
				for n := range perWorker {
					for own := range workers {
						miss := access(uint64(keys[own][n]))
						if miss {
							phaseMisses[n/4096]++
						}
						if n >= 4096 && n < 4608 && n%10 != 0 {
							earlyHotReads++
							if miss {
								earlyHotMisses++
							}
						}
					}
				}
				result := map[string]any{"workload": workload, "capacity": capacity, "policy": policy,
					"sha256": hex.EncodeToString(hash[:]), "operations": workers * perWorker,
					"phase_misses": phaseMisses, "phase1_first512_hot_misses": earlyHotMisses, "phase1_first512_hot_reads": earlyHotReads}
				data, err := json.Marshal(result)
				must(t, err)
				t.Logf("TRACE %s", data)
			}
		}
	}
}
