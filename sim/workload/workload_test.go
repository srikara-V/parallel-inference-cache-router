package workload

import (
	"bytes"
	"encoding/binary"
	"testing"
	"time"
)

func TestSiblingPrefixesAreByteIdentical(t *testing.T) {
	cfg := testConfig()
	cfg.Trees = 1
	cfg.FanOut = 3
	cfg.Depth = 2
	cfg.ToolCallProb = 0
	specs := Generate(cfg)

	byParent := map[string][]RequestSpec{}
	for _, spec := range specs {
		if spec.ParentID == "" {
			continue
		}
		byParent[spec.ParentID] = append(byParent[spec.ParentID], spec)
	}
	compared := 0
	for parent, siblings := range byParent {
		if len(siblings) < 2 {
			continue
		}
		compared++
		prefix := parentTokens(t, specs, parent)
		for _, sibling := range siblings {
			if len(sibling.Tokens) < len(prefix) {
				t.Fatalf("%s shorter than parent %s", sibling.BranchID, parent)
			}
			if !bytes.Equal(tokenBytes(sibling.Tokens[:len(prefix)]), tokenBytes(prefix)) {
				t.Fatalf("sibling %s does not share parent %s prefix", sibling.BranchID, parent)
			}
		}
		first := siblings[0]
		for _, sibling := range siblings[1:] {
			n := min(len(first.Tokens), len(sibling.Tokens), len(prefix))
			if !bytes.Equal(tokenBytes(first.Tokens[:n]), tokenBytes(sibling.Tokens[:n])) {
				t.Fatalf("siblings %s and %s prefixes differ", first.BranchID, sibling.BranchID)
			}
		}
	}
	if compared == 0 {
		t.Fatal("expected at least one sibling pair")
	}
}

func TestSameSeedSameStream(t *testing.T) {
	cfg := testConfig()
	a, b := Generate(cfg), Generate(cfg)
	if len(a) != len(b) {
		t.Fatalf("length %d vs %d", len(a), len(b))
	}
	for i := range a {
		if a[i].RequestID != b[i].RequestID || a[i].ArrivalTime != b[i].ArrivalTime ||
			!bytes.Equal(tokenBytes(a[i].Tokens), tokenBytes(b[i].Tokens)) {
			t.Fatalf("seed mismatch at %d", i)
		}
	}
}

func TestResumeExtendsPreviousTokens(t *testing.T) {
	cfg := testConfig()
	cfg.Trees = 1
	cfg.ToolCallProb = 1
	cfg.ToolPause = time.Millisecond
	cfg.LifetimeMin = time.Second
	cfg.LifetimeMax = time.Second
	specs := Generate(cfg)
	byBranch := map[string][]RequestSpec{}
	for _, spec := range specs {
		byBranch[spec.BranchID] = append(byBranch[spec.BranchID], spec)
	}
	resumes := 0
	for id, reqs := range byBranch {
		if len(reqs) < 2 {
			continue
		}
		resumes++
		first, second := reqs[0], reqs[1]
		if first.ArrivalTime > second.ArrivalTime {
			first, second = second, first
		}
		if len(second.Tokens) <= len(first.Tokens) {
			t.Fatalf("%s resume did not extend tokens", id)
		}
		if !bytes.Equal(tokenBytes(second.Tokens[:len(first.Tokens)]), tokenBytes(first.Tokens)) {
			t.Fatalf("%s resume prefix mismatch", id)
		}
	}
	if resumes == 0 {
		t.Fatal("expected tool-call resumes")
	}
}

func TestStreamIsTimeOrdered(t *testing.T) {
	specs := Generate(testConfig())
	if len(specs) == 0 {
		t.Fatal("empty stream")
	}
	for i := 1; i < len(specs); i++ {
		if specs[i].ArrivalTime < specs[i-1].ArrivalTime {
			t.Fatalf("out of order at %d", i)
		}
	}
}

func testConfig() Config {
	cfg := DefaultConfig()
	cfg.Seed = 42
	cfg.Trees = 3
	cfg.PrefixTokens = 128
	cfg.SuffixMin = 16
	cfg.SuffixMax = 48
	cfg.FanOut = 3
	cfg.Depth = 2
	cfg.LifetimeMin = 500 * time.Millisecond
	cfg.LifetimeMax = time.Second
	return cfg
}

func parentTokens(t *testing.T, specs []RequestSpec, parent string) []uint32 {
	t.Helper()
	for _, spec := range specs {
		if spec.BranchID == parent {
			return spec.Tokens
		}
	}
	t.Fatalf("missing parent %s", parent)
	return nil
}

func tokenBytes(tokens []uint32) []byte {
	buf := make([]byte, 4*len(tokens))
	for i, tok := range tokens {
		binary.BigEndian.PutUint32(buf[4*i:], tok)
	}
	return buf
}
