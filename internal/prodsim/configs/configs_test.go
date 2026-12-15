package configs

import (
	"fmt"
	"testing"

	"github.com/rioriost/pggql-tools/internal/prodsim/fixture"
	"github.com/rioriost/pggql-tools/internal/prodsim/seed"
	"github.com/rioriost/pggql-tools/internal/source/cosmos"
)

func TestCosmosContainerShardParityAndUniformBalance(t *testing.T) {
	plan, err := fixture.BuildPlan(fixture.PhaseTiny)
	if err != nil {
		t.Fatalf("BuildPlan: %v", err)
	}

	for _, numContainers := range []int{1, 2, 4, 8} {
		for _, vs := range plan.VertexSpecs {
			counts := make([]int, numContainers)
			for b := 0; b < 64; b++ {
				pk := fmt.Sprintf("%s-%d", vs.Label, b)
				gotSeed := seed.CosmosContainerIndexForPK(pk, numContainers)
				gotReader := cosmos.ContainerIndexForPartitionKey(pk, numContainers)
				if gotSeed != gotReader {
					t.Fatalf("vertex pk %q n=%d: seed=%d != reader=%d", pk, numContainers, gotSeed, gotReader)
				}
				counts[gotSeed]++
			}
			for shard, c := range counts {
				if c != 64/numContainers {
					t.Fatalf("vertex label %s shard %d count=%d, want %d", vs.Label, shard, c, 64/numContainers)
				}
			}
		}

		for _, es := range plan.EdgeSpecs {
			counts := make([]int, numContainers)
			for b := 0; b < 64; b++ {
				pk := fmt.Sprintf("%s-%d", es.Type, b)
				gotSeed := seed.CosmosContainerIndexForPK(pk, numContainers)
				gotReader := cosmos.ContainerIndexForPartitionKey(pk, numContainers)
				if gotSeed != gotReader {
					t.Fatalf("edge pk %q n=%d: seed=%d != reader=%d", pk, numContainers, gotSeed, gotReader)
				}
				counts[gotSeed]++
			}
			for shard, c := range counts {
				if c != 64/numContainers {
					t.Fatalf("edge type %s shard %d count=%d, want %d", es.Type, shard, c, 64/numContainers)
				}
			}
		}
	}

	containerSpec := "nosql_graph,nosql_graph_1,nosql_graph_2,nosql_graph_3,nosql_graph_4,nosql_graph_5,nosql_graph_6,nosql_graph_7"
	cfgNoSQL, err := GenerateJobConfig(Options{
		SourceKind:      "cosmos",
		CosmosContainer: containerSpec,
		TargetGraph:     "p3_cosmos_pg18",
	})
	if err != nil {
		t.Fatalf("GenerateJobConfig(cosmos): %v", err)
	}
	if len(cfgNoSQL.Source.Cosmos.Nodes[0].PartitionKeys) != 0 {
		t.Fatalf("expected container-wide physical pkranges (0 explicit node partition keys), got %d", len(cfgNoSQL.Source.Cosmos.Nodes[0].PartitionKeys))
	}
	if cfgNoSQL.Source.Cosmos.Nodes[0].Query != "SELECT * FROM c WHERE c.kind = 'node'" {
		t.Fatalf("unexpected node query: %q", cfgNoSQL.Source.Cosmos.Nodes[0].Query)
	}
	if len(cfgNoSQL.Source.Cosmos.Edges[0].PartitionKeys) != 0 {
		t.Fatalf("expected container-wide physical pkranges (0 explicit edge partition keys), got %d", len(cfgNoSQL.Source.Cosmos.Edges[0].PartitionKeys))
	}
	if cfgNoSQL.Source.Cosmos.Edges[0].Query != "SELECT * FROM c WHERE c.kind = 'edge'" {
		t.Fatalf("unexpected edge query: %q", cfgNoSQL.Source.Cosmos.Edges[0].Query)
	}

	gremlinSpec := "gremlin_graph,gremlin_graph_1,gremlin_graph_2,gremlin_graph_3,gremlin_graph_4,gremlin_graph_5,gremlin_graph_6,gremlin_graph_7"
	cfgGremlin, err := GenerateJobConfig(Options{
		SourceKind:      "gremlin",
		CosmosContainer: gremlinSpec,
		TargetGraph:     "p3_gremlin_pg18",
	})
	if err != nil {
		t.Fatalf("GenerateJobConfig(gremlin): %v", err)
	}
	if len(cfgGremlin.Source.Cosmos.Gremlin.Containers) != 8 {
		t.Fatalf("expected 8 gremlin containers, got %d", len(cfgGremlin.Source.Cosmos.Gremlin.Containers))
	}
	if len(cfgGremlin.Source.Cosmos.Gremlin.PartitionKeys) != 0 {
		t.Fatalf("expected container-wide physical pkranges (0 explicit gremlin partition keys), got %d", len(cfgGremlin.Source.Cosmos.Gremlin.PartitionKeys))
	}
}
