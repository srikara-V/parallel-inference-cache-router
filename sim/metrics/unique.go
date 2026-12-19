package metrics

import "cs426.yale.edu/kv/sim/workload"

type trie struct {
	next map[uint32]*trie
}

// uniqueTokens counts distinct prompt tokens across a tree. Shared prefixes
// contribute once, so extra recomputation shows up as duplicate prefill.
func uniqueTokens(specs []workload.RequestSpec) uint64 {
	roots := map[string]*trie{}
	for _, spec := range specs {
		root := roots[spec.TreeID]
		if root == nil {
			root = &trie{next: map[uint32]*trie{}}
			roots[spec.TreeID] = root
		}
		node := root
		for _, tok := range spec.Tokens {
			child := node.next[tok]
			if child == nil {
				child = &trie{next: map[uint32]*trie{}}
				node.next[tok] = child
			}
			node = child
		}
	}
	var total uint64
	for _, root := range roots {
		total += countNodes(root)
	}
	return total
}

func countNodes(node *trie) uint64 {
	var n uint64
	for _, child := range node.next {
		n += 1 + countNodes(child)
	}
	return n
}
