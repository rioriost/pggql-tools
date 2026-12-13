package cosmos

import (
	"context"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	"github.com/Azure/azure-sdk-for-go/sdk/data/azcosmos"
)

func TestSeedAndReadAzureCosmosDB(t *testing.T) {
	endpoint := strings.TrimSpace(os.Getenv("PGGQL_COSMOS_TEST_ENDPOINT"))
	if endpoint == "" {
		t.Skip("PGGQL_COSMOS_TEST_ENDPOINT not set; skipping live Azure Cosmos DB seed/read test")
	}
	dbName := strings.TrimSpace(os.Getenv("PGGQL_COSMOS_TEST_DATABASE"))
	if dbName == "" {
		dbName = "pggqltools"
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	cred, err := azidentity.NewDefaultAzureCredential(nil)
	if err != nil {
		t.Fatalf("NewDefaultAzureCredential: %v", err)
	}
	client, err := azcosmos.NewClient(endpoint, cred, nil)
	if err != nil {
		t.Fatalf("azcosmos.NewClient: %v", err)
	}

	upsertDocs := func(containerName string, docs []map[string]any) {
		c, err := client.NewContainer(dbName, containerName)
		if err != nil {
			t.Fatalf("NewContainer(%s): %v", containerName, err)
		}
		for _, doc := range docs {
			pkVal, _ := doc["partitionKey"].(string)
			raw, err := json.Marshal(doc)
			if err != nil {
				t.Fatalf("marshal doc: %v", err)
			}
			pk := azcosmos.NewPartitionKeyString(pkVal)
			if _, err := c.UpsertItem(ctx, pk, raw, nil); err != nil {
				t.Fatalf("UpsertItem into %s (id=%v): %v", containerName, doc["id"], err)
			}
		}
	}

	// 1. Seed NoSQL JSON Pointer containers ("vertices" and "edges")
	upsertDocs("vertices", []map[string]any{
		{
			"id":           "v-person-1",
			"partitionKey": "entity",
			"meta": map[string]any{
				"key":    "p-101",
				"labels": []string{"Employee", "Person"},
			},
			"payload": map[string]any{
				"name":    "Alice",
				"active":  true,
				"min_i32": int64(-2147483648),
				"big_i64": int64(5000000000),
				"score":   98.5,
				"salary":  json.Number("125000.5000"),
			},
		},
		{
			"id":           "v-person-2",
			"partitionKey": "entity",
			"meta": map[string]any{
				"key":    "p-102",
				"labels": []string{"Person"},
			},
			"payload": map[string]any{
				"name":    "Bob",
				"active":  false,
				"min_i32": int64(42),
				"big_i64": int64(100),
				"score":   0.0,
				"salary":  json.Number("0.0000"),
			},
		},
		{
			"id":           "v-company-1",
			"partitionKey": "entity",
			"meta": map[string]any{
				"key":    "c-1",
				"labels": []string{"Company"},
			},
			"payload": map[string]any{
				"name":   "CosmosCorp",
				"active": true,
				"score":  100.0,
				"salary": json.Number("999999.9900"),
			},
		},
	})

	upsertDocs("edges", []map[string]any{
		{
			"id":           "e-1",
			"partitionKey": "rel",
			"rel": map[string]any{
				"from":  "p-101",
				"to":    "c-1",
				"label": "WORKS_AT",
			},
			"props": map[string]any{
				"role":       "Principal Architect",
				"since":      int64(2021),
				"allocation": json.Number("1.0000"),
			},
		},
		{
			"id":           "e-2",
			"partitionKey": "rel",
			"rel": map[string]any{
				"from":  "p-102",
				"to":    "c-1",
				"label": "WORKS_AT",
			},
			"props": map[string]any{
				"role":       "Senior Engineer",
				"since":      int64(2023),
				"allocation": json.Number("0.7500"),
			},
		},
		{
			"id":           "e-3",
			"partitionKey": "rel",
			"rel": map[string]any{
				"from":  "p-101",
				"to":    "p-102",
				"label": "KNOWS",
			},
			"props": map[string]any{
				"role":       "peer",
				"since":      int64(2020),
				"allocation": json.Number("0.5000"),
			},
		},
	})

	// 2. Seed Gremlin container ("gremlin") with Gremlin vertex & edge backing documents
	upsertDocs("gremlin", []map[string]any{
		{
			"id":           "g-v1",
			"label":        "Person",
			"partitionKey": "g",
			"name": []map[string]any{
				{"id": "p1", "value": "Alice"},
			},
			"age": []map[string]any{
				{"id": "p2", "value": int64(-2147483648)},
			},
			"active": []map[string]any{
				{"id": "p3", "value": true},
			},
			"budget": []map[string]any{
				{"id": "p4", "value": json.Number("125000.5000")},
			},
		},
		{
			"id":           "g-v2",
			"label":        "Company",
			"partitionKey": "g",
			"name": []map[string]any{
				{"id": "p5", "value": "GremlinCorp"},
			},
			"active": []map[string]any{
				{"id": "p6", "value": true},
			},
			"budget": []map[string]any{
				{"id": "p7", "value": json.Number("999999.9900")},
			},
		},
		{
			"id":             "g-e1",
			"label":          "WORKS_AT",
			"_isEdge":        true,
			"_vertexId":      "g-v1",
			"_vertexLabel":   "Person",
			"_sink":          "g-v2",
			"_sinkLabel":     "Company",
			"_sinkPartition": "g",
			"partitionKey":   "g",
			"role":           "Architect",
			"since":          int64(2022),
		},
	})
}
