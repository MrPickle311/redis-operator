package controller

import (
	"fmt"
	"testing"

	"github.com/MrPickle311/redis-operator/internal/instancemanager"
)

func TestPlanSlots(t *testing.T) {
	// One node per shard: a, b, ... with the statuses given.
	topo := func(statuses ...*instancemanager.ClusterStatus) topology {
		nodes := make([]clusterNode, 0, len(statuses))
		for i, status := range statuses {
			pod := string(rune('a' + i))
			nodes = append(nodes, clusterNode{shard: int32(i), pod: pod, host: pod + ".svc", status: status})
		}
		return newTopology(nodes, nil)
	}
	three := []string{slotRange(0, 3), slotRange(1, 3), slotRange(2, 3)}
	tests := []struct {
		name   string
		topo   topology
		shards int32
		want   slotPlan
		// wantMove is the move as "slot from→to", when there is one.
		wantMove string
	}{
		{
			name: "is balanced when every shard serves its share",
			topo: topo(clusterNodeStatus("n0", nil, "", three[0]), clusterNodeStatus("n1", nil, "", three[1]),
				clusterNodeStatus("n2", nil, "", three[2])),
			shards: 3,
			want:   slotPlan{},
		},
		{
			name: "waits, without a count, while a node does not answer",
			topo: topo(clusterNodeStatus("n0", nil, "", three[0]), clusterNodeStatus("n1", nil, "", three[1]),
				clusterNodeStatus("n2", nil, "", three[2]), nil),
			shards: 4,
			want:   slotPlan{toMove: -1, wait: "every node to answer"},
		},
		{
			name: "waits while a slot has no master",
			topo: topo(clusterNodeStatus("n0", nil, "", three[0]), clusterNodeStatus("n1", nil, "", three[1]),
				clusterNodeStatus("n2", nil, "", "10922-16382"), clusterNodeStatus("n3", nil, "")),
			shards: 4,
			want: slotPlan{toMove: 4095,
				wait: "every slot to have a master, and for a slot on the way to name a node of a shard"},
		},
		{
			name: "moves the highest slot of the first overfull shard to the new one",
			topo: topo(clusterNodeStatus("n0", nil, "", three[0]), clusterNodeStatus("n1", nil, "", three[1]),
				clusterNodeStatus("n2", nil, "", three[2]), clusterNodeStatus("n3", nil, "")),
			shards:   4,
			want:     slotPlan{toMove: 4096},
			wantMove: "5460 a→d",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := planSlots(tt.topo, tt.shards)
			if got.toMove != tt.want.toMove || got.wait != tt.want.wait || got.balanced() != (tt.want.toMove == 0) {
				t.Errorf("planSlots() = {toMove: %d, wait: %q}, want {toMove: %d, wait: %q}",
					got.toMove, got.wait, tt.want.toMove, tt.want.wait)
			}
			if tt.wantMove != "" {
				if move := fmt.Sprintf("%d %s→%s", got.move.slot, got.move.from.pod, got.move.to.pod); move != tt.wantMove {
					t.Errorf("planSlots().move = %s, want %s", move, tt.wantMove)
				}
			}
		})
	}
}
