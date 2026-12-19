// Package index stores compressed prefixes. Its owner serializes mutations
// with placement so a lookup and reservation can be committed together.
package index

import (
	"maps"
	"slices"

	"cs426.yale.edu/kv/internal/cache"
)

type ID = cache.BlockID

type Match struct{ Resident, InFlight int }

type membership struct {
	resident bool
	attempts int
}

type node struct {
	edge     []ID
	children map[ID]*node
	workers  map[uint32]membership
}

type Tree struct{ root node }

func (tree *Tree) FindMatches(path []ID, active []uint32) map[uint32]Match {
	matches := make(map[uint32]Match, len(active))
	for _, worker := range active {
		matches[worker] = Match{}
	}
	current := &tree.root
	for depth := 0; depth < len(path); {
		current = current.children[path[depth]]
		if current == nil {
			break
		}
		n := common(current.edge, path[depth:])
		depth += n
		for worker, m := range current.workers {
			match, ok := matches[worker]
			if !ok {
				continue
			}
			if m.resident {
				match.Resident = depth
			}
			if m.attempts > 0 {
				match.InFlight = depth
			}
			matches[worker] = match
		}
		if n < len(current.edge) {
			break
		}
	}
	return matches
}

func common(a, b []ID) int {
	i := 0
	for i < min(len(a), len(b)) && a[i] == b[i] {
		i++
	}
	return i
}

// descend isolates the common edge, even when the new path ends inside it.
func (parent *node) descend(path []ID) *node {
	if parent.children == nil {
		parent.children = make(map[ID]*node)
	}
	child := parent.children[path[0]]
	if child == nil {
		child = &node{edge: slices.Clone(path), workers: make(map[uint32]membership)}
		parent.children[path[0]] = child
	} else if n := common(child.edge, path); n < len(child.edge) {
		head := &node{edge: child.edge[:n:n], workers: maps.Clone(child.workers)}
		child.edge = child.edge[n:]
		head.children = map[ID]*node{child.edge[0]: child}
		parent.children[path[0]] = head
		child = head
	}
	return child
}

func (parent *node) compact(key ID) {
	child := parent.children[key]
	if len(child.workers) == 0 {
		delete(parent.children, key)
		return
	}
	if len(child.children) != 1 {
		return
	}
	for _, next := range child.children {
		if maps.Equal(child.workers, next.workers) {
			child.edge = append(child.edge, next.edge...)
			child.children = next.children
		}
	}
}
