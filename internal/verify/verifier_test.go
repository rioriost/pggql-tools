package verify

import (
	"fmt"
	"math/rand"
	"os"
	"testing"
)

func TestDiskMultisetDigestMatchesInMemory(t *testing.T) {
	tests := []struct {
		name string
		sigs []string
	}{
		{
			name: "empty",
			sigs: nil,
		},
		{
			name: "single_element",
			sigs: []string{"node:1:Person:{name=Alice}"},
		},
		{
			name: "small_with_duplicates_and_reordering",
			sigs: []string{
				"edge:10->20:KNOWS:{since=2020}",
				"node:1:Person:{name=Alice}",
				"node:2:Person:{name=Bob}",
				"edge:10->20:KNOWS:{since=2020}",
				"node:3:Company:{name=Acme}",
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			expected := computeMultisetDigest(tc.sigs)

			d, err := newDiskMultisetDigest()
			if err != nil {
				t.Fatalf("newDiskMultisetDigest: %v", err)
			}
			dir := d.dir
			defer func() { _ = d.Close() }()

			for _, sig := range tc.sigs {
				d.Add(sig)
			}

			actual, err := d.Finalize()
			if err != nil {
				t.Fatalf("Finalize: %v", err)
			}
			if actual != expected {
				t.Fatalf("digest mismatch: got %s, want %s", actual, expected)
			}

			if err := d.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if _, err := os.Stat(dir); !os.IsNotExist(err) {
				t.Fatalf("expected temp dir %s to be removed on Close, stat err=%v", dir, err)
			}
		})
	}
}

func TestDiskMultisetDigestMultiThousandOrderIndependent(t *testing.T) {
	const count = 25000
	sigs := make([]string, count)
	for i := 0; i < count; i++ {
		sigs[i] = fmt.Sprintf("sig-%06d-payload-%d", i, (i*7919)%104729)
	}

	expected := computeMultisetDigest(sigs)

	// Permute the input order deterministically and feed into diskMultisetDigest.
	rng := rand.New(rand.NewSource(42))
	shuffled := make([]string, count)
	copy(shuffled, sigs)
	rng.Shuffle(len(shuffled), func(i, j int) {
		shuffled[i], shuffled[j] = shuffled[j], shuffled[i]
	})

	d, err := newDiskMultisetDigest()
	if err != nil {
		t.Fatalf("newDiskMultisetDigest: %v", err)
	}
	defer func() { _ = d.Close() }()

	for _, s := range shuffled {
		d.Add(s)
	}

	actual, err := d.Finalize()
	if err != nil {
		t.Fatalf("Finalize: %v", err)
	}
	if actual != expected {
		t.Fatalf("multi-thousand digest mismatch:\n got:  %s\n want: %s", actual, expected)
	}
}
