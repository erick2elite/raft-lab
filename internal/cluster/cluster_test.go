package cluster_test

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"raft-lab/internal/cluster"
	"raft-lab/internal/raft"
)

func eventually(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for: %s", timeout, desc)
}

func newFastCluster(t *testing.T, n int) *cluster.Cluster {
	t.Helper()
	c, err := cluster.New(cluster.Config{
		NodeCount:          n,
		DataDir:            t.TempDir(),
		TickInterval:       2 * time.Millisecond,
		HeartbeatInterval:  5 * time.Millisecond,
		ElectionTimeoutMin: 20 * time.Millisecond,
		ElectionTimeoutMax: 45 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("cluster.New: %v", err)
	}
	if err := c.Start(context.Background()); err != nil {
		t.Fatalf("cluster.Start: %v", err)
	}
	t.Cleanup(c.Close)
	return c
}

func TestClusterPartitionKillRestartPauseAndHeal(t *testing.T) {
	c := newFastCluster(t, 5)
	ctx := context.Background()

	var leaderID int
	eventually(t, 2*time.Second, "initial 5-node leader", func() bool {
		st := c.State(ctx)
		if st.Leader >= 0 {
			leaderID = st.Leader
			return true
		}
		return false
	})

	// Submit a command before partition.
	res, err := c.Submit(ctx, "SET before 1")
	if err != nil {
		t.Fatalf("Submit before partition: %v", err)
	}
	if res.Index != 1 {
		t.Fatalf("expected index 1, got %d", res.Index)
	}

	eventually(t, 2*time.Second, "initial command replicated to all 5 nodes", func() bool {
		st := c.State(ctx)
		for _, n := range st.Nodes {
			if n.KV["before"] != "1" {
				return false
			}
		}
		return true
	})

	// Partition leader into minority {leaderID, other} vs majority of 3 nodes.
	var minority, majority []int
	minority = append(minority, leaderID)
	for i := 0; i < 5; i++ {
		if i == leaderID {
			continue
		}
		if len(minority) < 2 {
			minority = append(minority, i)
		} else {
			majority = append(majority, i)
		}
	}
	if err := c.Partition([][]int{minority, majority}); err != nil {
		t.Fatalf("Partition: %v", err)
	}

	// Majority side must elect a new leader among its 3 nodes.
	var majorityLeader int
	eventually(t, 2*time.Second, "majority elects new leader", func() bool {
		st := c.State(ctx)
		for _, id := range majority {
			if st.Nodes[id].Role == "leader" && st.Nodes[id].Term > res.Term {
				majorityLeader = id
				return true
			}
		}
		return false
	})

	// Pause the new majority leader; remaining nodes should elect another leader.
	if err := c.Pause(majorityLeader, true); err != nil {
		t.Fatalf("Pause(%d): %v", majorityLeader, err)
	}
	if err := c.Kill(minority[1]); err != nil {
		t.Fatalf("Kill(%d): %v", minority[1], err)
	}

	// Unpause, restart killed node, and heal network.
	if err := c.Pause(majorityLeader, false); err != nil {
		t.Fatalf("Unpause(%d): %v", majorityLeader, err)
	}
	if err := c.Restart(minority[1]); err != nil {
		t.Fatalf("Restart(%d): %v", minority[1], err)
	}
	if err := c.Partition([][]int{{0, 1, 2, 3, 4}}); err != nil {
		t.Fatalf("Heal partition: %v", err)
	}

	// Submit another command after heal (retrying brief redirect if leadership shifted).
	eventually(t, 2*time.Second, "submit after heal succeeds", func() bool {
		_, err := c.Submit(ctx, "SET after 2")
		var nle *raft.NotLeaderError
		if errors.As(err, &nle) {
			return false
		}
		return err == nil
	})

	wantKV := map[string]string{"before": "1", "after": "2"}
	eventually(t, 3*time.Second, "all 5 nodes converge after heal", func() bool {
		st := c.State(ctx)
		for _, n := range st.Nodes {
			if n.Down || !reflect.DeepEqual(n.KV, wantKV) {
				return false
			}
		}
		return true
	})
}
