package main

import (
	"fmt"
	"sync"
)

// Document represents a search document.
type Document struct {
	ID   string
	Data string
}

// Shard represents a Lucene shard containing documents.
type Shard struct {
	ID        int
	Documents []Document
}

// Node represents a cluster node hosting shards.
type Node struct {
	ID     string
	Shards map[int]*Shard
	Online bool
	mu     sync.RWMutex
}

// ClusterState represents the current routing table of the cluster.
type ClusterState struct {
	RoutingTable map[int]string // ShardID -> NodeID
	mu           sync.RWMutex
}

// PITContext stores the pinned routing state at the time of PIT creation.
type PITContext struct {
	ID           string
	RoutingTable map[int]string // ShardID -> NodeID (pinned)
}

// SearchCoordinator coordinates search requests.
type SearchCoordinator struct {
	Nodes        map[string]*Node
	ClusterState *ClusterState
	PITContexts  map[string]*PITContext
	mu           sync.RWMutex
}

// NewSearchCoordinator initializes a new SearchCoordinator.
func NewSearchCoordinator() *SearchCoordinator {
	return &SearchCoordinator{
		Nodes:        make(map[string]*Node),
		ClusterState: &ClusterState{RoutingTable: make(map[int]string)},
		PITContexts:  make(map[string]*PITContext),
	}
}

// CreatePIT creates a Point-in-Time context, pinning the current routing table.
func (sc *SearchCoordinator) CreatePIT(pitID string) *PITContext {
	sc.ClusterState.mu.RLock()
	defer sc.ClusterState.mu.RUnlock()

	pinnedRouting := make(map[int]string)
	for shardID, nodeID := range sc.ClusterState.RoutingTable {
		pinnedRouting[shardID] = nodeID
	}

	pit := &PITContext{
		ID:           pitID,
		RoutingTable: pinnedRouting,
	}

	sc.mu.Lock()
	sc.PITContexts[pitID] = pit
	sc.mu.Unlock()

	return pit
}

// RelocateShard moves a shard from source node to target node and updates cluster state.
func (sc *SearchCoordinator) RelocateShard(shardID int, sourceNodeID, targetNodeID string) {
	sc.ClusterState.mu.Lock()
	defer sc.ClusterState.mu.Unlock()

	sourceNode := sc.Nodes[sourceNodeID]
	targetNode := sc.Nodes[targetNodeID]

	sourceNode.mu.Lock()
	shard, exists := sourceNode.Shards[shardID]
	sourceNode.mu.Unlock()

	if exists {
		targetNode.mu.Lock()
		targetNode.Shards[shardID] = shard
		targetNode.mu.Unlock()

		// Update active cluster state routing table to point to target node
		sc.ClusterState.RoutingTable[shardID] = targetNodeID
	}
}

// Search executes a search query. If pitID is provided, it uses the PIT context.
func (sc *SearchCoordinator) Search(pitID string) ([]Document, error) {
	var routingTable map[int]string

	if pitID != "" {
		sc.mu.RLock()
		pit, exists := sc.PITContexts[pitID]
		sc.mu.RUnlock()

		if !exists {
			return nil, fmt.Errorf("SearchContextMissingException: PIT context %s not found", pitID)
		}
		// CRITICAL FIX: Strictly use the pinned routing table from the PIT context,
		// NOT the active cluster state routing table.
		routingTable = pit.RoutingTable
	} else {
		// Standard search uses the active cluster state
		sc.ClusterState.mu.RLock()
		routingTable = make(map[int]string)
		for shardID, nodeID := range sc.ClusterState.RoutingTable {
			routingTable[shardID] = nodeID
		}
		sc.ClusterState.mu.RUnlock()
	}

	var results []Document
	seenDocs := make(map[string]bool)

	// Query the nodes based on the resolved routing table
	for shardID, nodeID := range routingTable {
		node, exists := sc.Nodes[nodeID]
		if !exists || !node.Online {
			// If a node hosting a PIT context becomes completely unavailable, fail gracefully
			return nil, fmt.Errorf("SearchContextMissingException: Node %s hosting PIT shard %d is unavailable", nodeID, shardID)
		}

		node.mu.RLock()
		shard, shardExists := node.Shards[shardID]
		if shardExists {
			for _, doc := range shard.Documents {
				if !seenDocs[doc.ID] {
					seenDocs[doc.ID] = true
					results = append(results, doc)
				} else {
					node.mu.RUnlock()
					return nil, fmt.Errorf("Duplicate document detected: %s", doc.ID)
				}
			}
		}
		node.mu.RUnlock()
	}

	return results, nil
}

func main() {
	// Initialize coordinator and nodes
	sc := NewSearchCoordinator()
	nodeA := &Node{ID: "node_A", Shards: make(map[int]*Shard), Online: true}
	nodeB := &Node{ID: "node_B", Shards: make(map[int]*Shard), Online: true}
	sc.Nodes["node_A"] = nodeA
	sc.Nodes["node_B"] = nodeB

	// Create index with 2 shards and index 1000 documents (500 per shard)
	shard0 := &Shard{ID: 0, Documents: []Document{}}
	shard1 := &Shard{ID: 1, Documents: []Document{}}

	for i := 1; i <= 500; i++ {
		shard0.Documents = append(shard0.Documents, Document{ID: fmt.Sprintf("doc_%d", i), Data: fmt.Sprintf("data_%d", i)})
	}
	for i := 501; i <= 1000; i++ {
		shard1.Documents = append(shard1.Documents, Document{ID: fmt.Sprintf("doc_%d", i), Data: fmt.Sprintf("data_%d", i)})
	}

	nodeA.Shards[0] = shard0
	nodeA.Shards[1] = shard1

	sc.ClusterState.RoutingTable[0] = "node_A"
	sc.ClusterState.RoutingTable[1] = "node_A"

	// 1. Create PIT context
	pitID := "pit_session_1"
	sc.CreatePIT(pitID)
	fmt.Println("PIT created successfully.")

	// 2. Trigger manual shard relocation of shard 1 from node_A to node_B
	fmt.Println("Relocating shard 1 from node_A to node_B...")
	sc.RelocateShard(1, "node_A", "node_B")

	// 3. Execute search using PIT ID during/after relocation
	results, err := sc.Search(pitID)
	if err != nil {
		fmt.Printf("Search failed: %v\n", err)
		return
	}

	fmt.Printf("Search returned %d documents.\n", len(results))
	if len(results) == 1000 {
		fmt.Println("Success: No duplicate documents retrieved during shard relocation!")
	} else {
		fmt.Printf("Failure: Expected 1000 documents, got %d\n", len(results))
	}
}