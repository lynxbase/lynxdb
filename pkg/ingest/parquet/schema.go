// Package parquet reads Parquet files into the batches of the columnar
// store: a row becomes an event and a column a field, a struct's members are
// fields named by their path, a list is an array and a map is an object
// whose keys name fields.
package parquet

import (
	"errors"
	"fmt"
	"strings"

	"github.com/parquet-go/parquet-go/deprecated"
	"github.com/parquet-go/parquet-go/format"
)

// ErrSchema reports a schema that the reader cannot make fields of.
var ErrSchema = errors.New("parquet: unsupported schema")

type shape uint8

const (
	leafShape shape = iota
	structShape
	listShape
	mapShape
)

// node is a field of a file's schema. A struct holds its members, a list its
// element and a map its key and its value as children.
type node struct {
	name     string
	shape    shape
	children []*node
	// defined is the definition level from which the leaves of the node
	// show that it holds a value. A list or a map holds an element from
	// elem on, and its elements start at repetition level rep.
	defined, elem, rep int
	// first is the first leaf of the node, whose levels tell what the node
	// holds.
	first *node
	// leaves lists the leaves of the node in the order of the file's
	// columns.
	leaves []*node

	// column and conv describe a leaf.
	column int
	conv   conversion
	// path names a node that is not inside a list or a map, and mapID
	// numbers a map for the key caches of a reader.
	path  string
	mapID int
}

// schema is the tree of a file's fields.
type schema struct {
	root    *node
	columns []*node // the leaves, by column
	maps    int
}

func readSchema(elems []format.SchemaElement, binaryAsString bool) (*schema, error) {
	if len(elems) == 0 {
		return nil, fmt.Errorf("%w: the file has no schema", ErrSchema)
	}
	p := &schemaParser{elems: elems, i: 1, binaryAsString: binaryAsString}
	root := &node{name: elems[0].Name, shape: structShape}
	for range numChildren(&elems[0]) {
		child, err := p.parse(0, 0)
		if err != nil {
			return nil, err
		}
		root.children = append(root.children, child)
	}
	if p.i != len(elems) {
		return nil, fmt.Errorf("%w: %d schema elements are outside the tree", ErrSchema, len(elems)-p.i)
	}
	s := &schema{root: root}
	s.index(root, "", true)
	if len(s.columns) != p.leaves {
		return nil, fmt.Errorf("%w: the schema has %d leaves, its parser %d", ErrSchema, len(s.columns), p.leaves)
	}

	return s, nil
}

// index sets the paths of the nodes outside lists and maps, the first leaf
// and the leaves of every node, and the numbers of the maps.
func (s *schema) index(n *node, prefix string, static bool) {
	if static && n != s.root {
		n.path = n.name
		if prefix != "" {
			n.path = prefix + "." + n.name
		}
	}
	if n.shape == leafShape {
		n.first, n.leaves = n, []*node{n}
		s.columns = append(s.columns, n)

		return
	}
	if n.shape == mapShape {
		n.mapID = s.maps
		s.maps++
	}
	inner := static && n.shape == structShape
	for _, c := range n.children {
		s.index(c, n.path, inner)
		n.leaves = append(n.leaves, c.leaves...)
	}
	if len(n.leaves) > 0 {
		n.first = n.leaves[0]
	}
}

type schemaParser struct {
	elems          []format.SchemaElement
	i, leaves      int
	binaryAsString bool
}

// parse reads the element at p.i and those under it.
func (p *schemaParser) parse(parentDef, parentRep int) (*node, error) {
	if p.i >= len(p.elems) {
		return nil, fmt.Errorf("%w: the schema ends inside a group", ErrSchema)
	}
	e := &p.elems[p.i]
	p.i++
	def, rep := parentDef, parentRep
	switch repetition(e) {
	case format.Optional:
		def++
	case format.Repeated:
		// A repeated field without a list annotation is a list of it,
		// never null and empty when it repeats no time.
		elem, err := p.parseAs(e, def+1, rep+1)
		if err != nil {
			return nil, err
		}

		return &node{name: e.Name, shape: listShape, defined: def, elem: def + 1, rep: rep + 1, children: []*node{elem}}, nil
	}

	return p.parseAs(e, def, rep)
}

// parseAs reads e, already taken, as a field at the levels given.
func (p *schemaParser) parseAs(e *format.SchemaElement, def, rep int) (*node, error) {
	if !e.NumChildren.Valid || e.Type.Valid && e.NumChildren.V == 0 {
		n := &node{name: e.Name, shape: leafShape, defined: def, rep: rep, column: p.leaves}
		p.leaves++
		var err error
		if n.conv, err = conversionOf(e, p.binaryAsString); err != nil {
			return nil, err
		}

		return n, nil
	}
	kids := numChildren(e)
	switch {
	case isList(e) && kids == 1 && p.i < len(p.elems) && repetition(&p.elems[p.i]) == format.Repeated:
		c := &p.elems[p.i]
		p.i++
		var elem *node
		var err error
		// The backward-compatibility rules of the format: a repeated
		// primitive, a repeated group of several fields, or one named
		// array or <list>_tuple is the element itself.
		if !c.NumChildren.Valid || numChildren(c) != 1 || c.Name == "array" || c.Name == e.Name+"_tuple" {
			elem, err = p.parseAs(c, def+1, rep+1)
		} else {
			elem, err = p.parse(def+1, rep+1)
		}
		if err != nil {
			return nil, err
		}

		return &node{name: e.Name, shape: listShape, defined: def, elem: def + 1, rep: rep + 1, children: []*node{elem}}, nil
	case isMap(e) && kids == 1 && p.i < len(p.elems) && repetition(&p.elems[p.i]) == format.Repeated && numChildren(&p.elems[p.i]) >= 1:
		kv := &p.elems[p.i]
		p.i++
		n := &node{name: e.Name, shape: mapShape, defined: def, elem: def + 1, rep: rep + 1}
		for range numChildren(kv) {
			c, err := p.parse(def+1, rep+1)
			if err != nil {
				return nil, err
			}
			n.children = append(n.children, c)
		}
		switch len(n.children) {
		case 1:
			// A map without values is a list of its keys.
			n.shape = listShape
		case 2:
		default:
			return nil, fmt.Errorf("%w: map %s has %d fields in its entries", ErrSchema, e.Name, len(n.children))
		}
		if n.shape == mapShape && n.children[0].shape != leafShape {
			return nil, fmt.Errorf("%w: map %s has keys that are not of a primitive type", ErrSchema, e.Name)
		}

		return n, nil
	}
	n := &node{name: e.Name, shape: structShape, defined: def, rep: rep}
	for range kids {
		c, err := p.parse(def, rep)
		if err != nil {
			return nil, err
		}
		n.children = append(n.children, c)
	}

	return n, nil
}

func numChildren(e *format.SchemaElement) int {
	if !e.NumChildren.Valid || e.NumChildren.V < 0 {
		return 0
	}

	return int(e.NumChildren.V)
}

func repetition(e *format.SchemaElement) format.FieldRepetitionType {
	if !e.RepetitionType.Valid {
		return format.Required
	}

	return e.RepetitionType.V
}

func isList(e *format.SchemaElement) bool {
	if _, ok := e.LogicalType.Value.(*format.ListType); ok {
		return true
	}

	return e.ConvertedType.Valid && e.ConvertedType.V == deprecated.List
}

func isMap(e *format.SchemaElement) bool {
	if _, ok := e.LogicalType.Value.(*format.MapType); ok {
		return true
	}

	return e.ConvertedType.Valid && (e.ConvertedType.V == deprecated.Map || e.ConvertedType.V == deprecated.MapKeyValue)
}

// source is a node that takes its values from its own leaves: a leaf, a
// list or a map outside lists and maps; the members of a struct outside them
// are sources of their own.
type source struct {
	n   *node
	pos int // order in the schema
}

// simple reports whether the source is a leaf outside lists, one value or
// none per row.
func (s *source) simple() bool { return s.n.shape == leafShape && s.n.rep == 0 }

func (s *schema) sources(dst []*source, n *node) []*source {
	if n.shape == structShape {
		for _, c := range n.children {
			dst = s.sources(dst, c)
		}

		return dst
	}
	if n.shape == leafShape && n.conv.op == opNull {
		return dst
	}

	return append(dst, &source{n: n, pos: len(dst)})
}

// overlaps reports whether two sources can give a row values of one field:
// two sources of one path, or a map and a source whose path starts with the
// map's.
func overlaps(a, b *source) bool {
	pa, pb := a.n.path, b.n.path
	switch {
	case pa == pb:
		return true
	case a.n.shape == mapShape && strings.HasPrefix(pb, pa+"."):
		return true
	case b.n.shape == mapShape && strings.HasPrefix(pa, pb+"."):
		return true
	}

	return false
}

// groups puts the sources that can give a row values of one field in one
// group, in the order of the schema, and orders the groups by their first
// source.
func groups(srcs []*source) [][]*source {
	parent := make([]int, len(srcs))
	for i := range parent {
		parent[i] = i
	}
	find := func(i int) int {
		for parent[i] != i {
			parent[i] = parent[parent[i]]
			i = parent[i]
		}

		return i
	}
	// Most schemas have no overlap; sorting by path would find it faster
	// for very wide ones, but the check is per file, not per row.
	for i := range srcs {
		for j := i + 1; j < len(srcs); j++ {
			if overlaps(srcs[i], srcs[j]) {
				if ri, rj := find(i), find(j); ri != rj {
					parent[max(ri, rj)] = min(ri, rj)
				}
			}
		}
	}
	byRoot := map[int]int{}
	var out [][]*source
	for i, s := range srcs {
		r := find(i)
		g, ok := byRoot[r]
		if !ok {
			g = len(out)
			byRoot[r] = g
			out = append(out, nil)
		}
		out[g] = append(out[g], s)
	}

	return out
}

// wanted reports whether a source can give one of the fields of a query:
// a field that names the source's path, a path under it, or one above it.
func wanted(s *source, fields []string) bool {
	p := s.n.path
	for _, f := range fields {
		if f == p || strings.HasPrefix(p, f+".") || strings.HasPrefix(f, p+".") {
			return true
		}
	}

	return false
}
