// SPDX-License-Identifier: MIT
// Rebuild both expected roots for this repository's fixed supply-chain dataset.
// Uses the original row generator but independent serialization and aggregation.
// Run with GREMLIN=1 to include typed partition identities.
package main

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	f "github.com/rioriost/pggql-tools/internal/prodsim/fixture"
	"math"
	"os"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

var gremlin = os.Getenv("GREMLIN") == "1"

const leafSize int64 = 100000

type shard struct {
	kind, name                 string
	start, count, limit, first int64
	node                       f.VertexSpec
	edge                       f.EdgeSpec
	file                       string
	manifest                   string
	leaves                     []string
}

func bits(v string) string {
	x, e := strconv.ParseFloat(v, 64)
	if e != nil {
		panic(e)
	}
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], math.Float64bits(x))
	return hex.EncodeToString(b[:])
}

// All generated string literals are free of CSV/JSON delimiters and escapes.
func canonical(t *shard, r []string, vs map[string]f.VertexSpec) string {
	if t.kind == "v" {
		status := "null"
		if r[5] != "" {
			status = "t20:\"" + r[5] + "\""
		}
		return "v\t" + t.name + "\t" + r[0] + "\t" + r[1] + "\t" + `{"active":t17:` + r[7] + `,"created_at":t20:"` + r[4] + `","description":t20:"` + r[11] + `","external_id":t20:"` + r[1] + `","global_seq":t21:i64:` + r[9] + `,"name":t20:"` + r[2] + `","region":t20:"` + r[3] + `","score":t19:` + bits(r[6]) + `,"source_key":t18:` + r[0] + `,"status":` + status + `,"tier_rank":t18:` + r[8] + `,"unit_cost":t21:dec(4):` + r[10] + "}\n"
	}
	endpoint := func(label, id string) string {
		k, e := strconv.ParseInt(id, 10, 64)
		if e != nil {
			panic(e)
		}
		spec := vs[label]
		if k < spec.FirstKey || k >= spec.FirstKey+spec.Count {
			panic("bad endpoint")
		}
		s := strconv.FormatInt(k-spec.FirstKey+1, 10)
		return label + ":" + strings.ToLower(label) + "-" + "000000000000"[:12-len(s)] + s
	}
	return "e\t" + t.name + "\t" + r[0] + "\t" + r[1] + "\t" + endpoint(t.edge.Start, r[2]) + "\t" + endpoint(t.edge.End, r[3]) + "\t" + `{"batch_epoch":t21:i64:` + r[6] + `,"distance_km":t19:` + bits(r[8]) + `,"expedited":t17:` + r[9] + `,"freight_cost":t21:dec(4):` + r[10] + `,"notes":t20:"` + r[11] + `","occurred_at":t20:"` + r[4] + `","quantity":t18:` + r[5] + `,"relationship_id":t20:"` + r[1] + `","source_key":t18:` + r[0] + `,"status":t20:"` + r[7] + "\"}\n"
}
func calc(t *shard, p f.Plan, vs map[string]f.VertexSpec) {
	header := f.VertexCSVHeader
	if t.kind == "e" {
		header = f.EdgeCSVHeader
	}
	raw, leaf := sha256.New(), sha256.New()
	size, _ := raw.Write([]byte(strings.Join(header, ",") + "\n"))
	end := t.start + t.count
	// Each shard owns all leaves that START in its interval, even when a leaf crosses the boundary.
	firstLeaf := (t.start + leafSize - 1) / leafSize * leafSize
	last := min(t.limit, (end+leafSize-1)/leafSize*leafSize)
	if firstLeaf >= end {
		last = end
	}
	for i := t.start; i < last; i++ {
		var r []string
		if t.kind == "v" {
			r = f.GenerateVertexRecord(f.DefaultSeed, t.node, i).CSVRow()
		} else {
			r = f.GenerateEdgeRecord(f.DefaultSeed, p, t.edge, i).CSVRow()
		}
		if i < end {
			n, _ := raw.Write([]byte(strings.Join(r, ",") + "\n"))
			size += n
		}
		if i < firstLeaf {
			continue
		}
		leaf.Write([]byte(canonical(t, r, vs)))
		if gremlin {
			id, _ := strconv.ParseInt(r[0], 10, 64)
			label, pk, kind, name := t.name, id, byte('n'), fmt.Sprintf("v-%012d", id)
			if t.kind == "e" {
				label = t.edge.Start
				pk, _ = strconv.ParseInt(r[2], 10, 64)
				kind = 'e'
				name = fmt.Sprintf("e-%015d", id)
			}
			scope := strconv.Quote(fmt.Sprintf("%s-%d", label, pk%64))
			leaf.Write([]byte{1, kind, 0, byte(len(scope))})
			leaf.Write([]byte(scope))
			leaf.Write([]byte{2, 0, 0, 0, byte(len(name))})
			leaf.Write([]byte(name))
		}
		if (i+1)%leafSize == 0 || i+1 == t.limit {
			t.leaves = append(t.leaves, fmt.Sprintf("%s\t%s\t%d\t%d\t%d\t%d\t%x\n", t.kind, t.name, i/leafSize, t.first+i/leafSize*leafSize, t.first+i, i%leafSize+1, leaf.Sum(nil)))
			leaf.Reset()
		}
	}
	t.manifest = fmt.Sprintf("%s\t%x\t%d\t%d\n", t.file, raw.Sum(nil), t.count, size)
}
func main() {
	started := time.Now()
	p, e := f.BuildPlan(f.Phase(os.Args[1]))
	if e != nil {
		panic(e)
	}
	shards, e := strconv.ParseInt(os.Args[2], 10, 64)
	if e != nil || shards <= 0 {
		panic("invalid shard count")
	}
	vs := map[string]f.VertexSpec{}
	var ts []*shard
	add := func(t shard, dir string) {
		for j := int64(0); j < shards; j++ {
			s := t
			s.start = j*(s.limit/shards) + min(j, s.limit%shards)
			s.count = s.limit / shards
			if j < s.limit%shards {
				s.count++
			}
			if s.count == 0 {
				continue
			}
			s.file = fmt.Sprintf("%s/%s/part-%05d.csv", dir, s.name, j)
			ts = append(ts, &s)
		}
	}
	for _, v := range p.VertexSpecs {
		vs[v.Label] = v
		add(shard{kind: "v", name: v.Label, limit: v.Count, first: v.FirstKey, node: v}, "nodes")
	}
	for _, v := range p.EdgeSpecs {
		add(shard{kind: "e", name: v.Type, limit: v.Count, first: v.FirstKey, edge: v}, "edges")
	}
	work := append([]*shard{}, ts...)
	sort.Slice(work, func(i, j int) bool { return work[i].count > work[j].count })
	ch := make(chan *shard)
	var wg sync.WaitGroup
	for i := 0; i < runtime.GOMAXPROCS(0); i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for t := range ch {
				calc(t, p, vs)
			}
		}()
	}
	for _, t := range work {
		ch <- t
	}
	close(ch)
	wg.Wait()
	var files []string
	raw, rd := sha256.New(), sha256.New()
	n := 0
	for _, t := range ts {
		files = append(files, t.manifest)
		for _, l := range t.leaves {
			rd.Write([]byte(l))
			n++
		}
	}
	sort.Strings(files)
	raw.Write([]byte(strings.Join(files, "")))
	fmt.Printf("%s shards=%d rows=%d leaves=%d fixture=%x range=%x elapsed=%s\n", p.Phase, shards, p.VertexTotal+p.EdgeTotal, n, raw.Sum(nil), rd.Sum(nil), time.Since(started))
}
