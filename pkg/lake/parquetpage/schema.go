package parquetpage

import (
	"fmt"

	"github.com/lynxbase/parquet-go/deprecated"
	"github.com/lynxbase/parquet-go/format"

	"github.com/lynxbase/lynxdb/pkg/vec"
)

// Shape describes the structural role of a Schema Node.
type Shape uint8

const (
	ShapeLeaf Shape = iota
	ShapeStruct
	ShapeList
	ShapeMap
)

// Node is one element in a parsed Parquet schema tree.
type Node struct {
	Name       string
	Path       string // dotted path outside lists and maps
	Shape      Shape
	FieldID    int32 // Iceberg field ID, or -1 when unset
	Defined    int   // definition level from which this node is non-null
	Elem       int   // definition level from which a list/map holds an element
	Rep        int   // repetition level at which a list/map's elements repeat
	Children   []*Node
	First      *Leaf   // first leaf under this node
	Leaves     []*Leaf // all leaves under this node in Parquet column order
	Leaf       *Leaf   // non-nil when Shape == ShapeLeaf
	TopLogical *Node   // top-level logical column (leaf outside lists/maps, or outermost list/map)
}

// Kind returns the target LynxDB vec.Kind for this logical column node.
func (n *Node) Kind() vec.Kind {
	if n.Shape == ShapeLeaf && n.Leaf != nil && n.Rep == 0 {
		return n.Leaf.Kind()
	}

	return vec.KindVariant
}

// LeafCols returns the Parquet leaf column indices belonging to n.
func (n *Node) LeafCols() []uint32 {
	out := make([]uint32, len(n.Leaves))
	for i, lf := range n.Leaves {
		out[i] = lf.ColIdx
	}

	return out
}

// Leaf describes one primitive Parquet column chunk leaf.
type Leaf struct {
	ColIdx      uint32 // 0-based Parquet leaf column index
	Name        string
	Path        string // dotted path when not inside a list/map
	FieldID     int32  // Iceberg field ID, or -1 when unset
	MaxDefLevel int
	MaxRepLevel int
	TypeLength  int32 // FIXED_LEN_BYTE_ARRAY byte width (0 otherwise)
	Conv        Conversion
	Node        *Node
	TopLogical  *Node // top-level logical source node owning this leaf
}

// Kind returns the default LynxDB vec.Kind for this leaf when materialized directly.
func (l *Leaf) Kind() vec.Kind {
	if l.MaxRepLevel > 0 {
		return vec.KindVariant
	}

	return l.Conv.VecKind()
}

// Schema is the parsed Parquet schema tree with O(1) lookup by leaf column
// index, dotted column path, and Iceberg field ID.
type Schema struct {
	Root         *Node
	leaves       []*Leaf
	sources      []*Node
	byPath       map[string]*Node
	byFieldID    map[int32]*Node
	leafByID     map[int32]*Leaf
	binaryAsText bool
}

// ParseSchema parses Parquet Thrift SchemaElements into a Schema.
func ParseSchema(elems []format.SchemaElement, binaryAsString bool) (*Schema, error) {
	if len(elems) == 0 {
		return nil, fmt.Errorf("%w: schema has no elements", ErrSchema)
	}
	p := &schemaParser{
		elems:          elems,
		i:              1,
		binaryAsString: binaryAsString,
	}
	root := &Node{
		Name:    elems[0].Name,
		Shape:   ShapeStruct,
		FieldID: fieldIDOf(&elems[0]),
	}
	for range numChildren(&elems[0]) {
		child, err := p.parse(0, 0)
		if err != nil {
			return nil, err
		}
		root.Children = append(root.Children, child)
	}
	if p.i != len(elems) {
		return nil, fmt.Errorf("%w: %d schema elements are outside the tree", ErrSchema, len(elems)-p.i)
	}

	s := &Schema{
		Root:         root,
		byPath:       make(map[string]*Node, p.leaves),
		byFieldID:    make(map[int32]*Node),
		leafByID:     make(map[int32]*Leaf),
		binaryAsText: binaryAsString,
	}
	s.index(root, "", true, nil)
	if len(s.leaves) != p.leaves {
		return nil, fmt.Errorf("%w: schema has %d leaves, parser saw %d", ErrSchema, len(s.leaves), p.leaves)
	}
	s.collectSources(root)

	return s, nil
}

// SchemaFromFileMetaData parses the Schema from a Parquet FileMetaData footer.
func SchemaFromFileMetaData(meta *format.FileMetaData, binaryAsString bool) (*Schema, error) {
	if meta == nil {
		return nil, fmt.Errorf("%w: nil file metadata", ErrSchema)
	}

	return ParseSchema(meta.Schema, binaryAsString)
}

// Leaves returns all primitive Parquet leaf columns in file column order.
func (s *Schema) Leaves() []*Leaf {
	if s == nil {
		return nil
	}

	return s.leaves
}

// NumLeaves returns the number of primitive Parquet leaf columns.
func (s *Schema) NumLeaves() int {
	if s == nil {
		return 0
	}

	return len(s.leaves)
}

// Leaf returns the primitive leaf metadata at 0-based Parquet column index idx.
func (s *Schema) Leaf(idx uint32) (*Leaf, bool) {
	if s == nil || int(idx) >= len(s.leaves) {
		return nil, false
	}

	return s.leaves[idx], true
}

// Sources returns top-level logical columns (flat/struct leaves, lists, and maps).
func (s *Schema) Sources() []*Node {
	if s == nil {
		return nil
	}

	return s.sources
}

// ByPath looks up a node by dotted path (outside lists and maps).
func (s *Schema) ByPath(path string) (*Node, bool) {
	if s == nil {
		return nil, false
	}
	n, ok := s.byPath[path]

	return n, ok
}

// ByFieldID looks up any schema node by positive Iceberg field ID.
func (s *Schema) ByFieldID(fieldID int32) (*Node, bool) {
	if s == nil || fieldID <= 0 {
		return nil, false
	}
	n, ok := s.byFieldID[fieldID]

	return n, ok
}

// LeafByFieldID looks up a primitive leaf column by positive Iceberg field ID.
func (s *Schema) LeafByFieldID(fieldID int32) (*Leaf, bool) {
	if s == nil || fieldID <= 0 {
		return nil, false
	}
	lf, ok := s.leafByID[fieldID]

	return lf, ok
}

func (s *Schema) index(n *Node, prefix string, static bool, topLogical *Node) {
	if static && n != s.Root {
		n.Path = n.Name
		if prefix != "" {
			n.Path = prefix + "." + n.Name
		}
		if _, exists := s.byPath[n.Path]; !exists {
			s.byPath[n.Path] = n
		}
	}
	if n.FieldID > 0 {
		if _, exists := s.byFieldID[n.FieldID]; !exists {
			s.byFieldID[n.FieldID] = n
		}
	}

	curTop := topLogical
	if curTop == nil && n != s.Root && n.Shape != ShapeStruct {
		curTop = n
	}
	n.TopLogical = curTop

	if n.Shape == ShapeLeaf {
		lf := n.Leaf
		lf.Path = n.Path
		lf.TopLogical = curTop
		n.First = lf
		n.Leaves = []*Leaf{lf}
		s.leaves = append(s.leaves, lf)
		if lf.FieldID > 0 {
			if _, exists := s.leafByID[lf.FieldID]; !exists {
				s.leafByID[lf.FieldID] = lf
			}
		}

		return
	}

	inner := static && n.Shape == ShapeStruct
	for _, c := range n.Children {
		s.index(c, n.Path, inner, curTop)
		n.Leaves = append(n.Leaves, c.Leaves...)
	}
	if len(n.Leaves) > 0 {
		n.First = n.Leaves[0]
	}
}

func (s *Schema) collectSources(n *Node) {
	if n.Shape == ShapeStruct {
		for _, c := range n.Children {
			s.collectSources(c)
		}

		return
	}
	if n.Shape == ShapeLeaf && n.Leaf != nil && n.Leaf.Conv.Op == OpNull {
		return
	}
	s.sources = append(s.sources, n)
}

type schemaParser struct {
	elems          []format.SchemaElement
	i              int
	leaves         int
	binaryAsString bool
}

func (p *schemaParser) parse(parentDef, parentRep int) (*Node, error) {
	if p.i >= len(p.elems) {
		return nil, fmt.Errorf("%w: schema ends inside a group", ErrSchema)
	}
	e := &p.elems[p.i]
	p.i++
	def, rep := parentDef, parentRep
	switch repetition(e) {
	case format.Optional:
		def++
	case format.Repeated:
		// A repeated element without a LIST annotation is a list of itself.
		elem, err := p.parseAs(e, def+1, rep+1)
		if err != nil {
			return nil, err
		}

		return &Node{
			Name:     e.Name,
			Shape:    ShapeList,
			FieldID:  fieldIDOf(e),
			Defined:  def,
			Elem:     def + 1,
			Rep:      rep + 1,
			Children: []*Node{elem},
		}, nil
	}

	return p.parseAs(e, def, rep)
}

func (p *schemaParser) parseAs(e *format.SchemaElement, def, rep int) (*Node, error) {
	if !e.NumChildren.Valid || (e.Type.Valid && e.NumChildren.V == 0) {
		conv, err := ConversionOf(e, p.binaryAsString)
		if err != nil {
			return nil, err
		}
		fid := fieldIDOf(e)
		var typeLen int32
		if e.TypeLength.Valid {
			typeLen = e.TypeLength.V
		}
		lf := &Leaf{
			ColIdx:      uint32(p.leaves),
			Name:        e.Name,
			FieldID:     fid,
			MaxDefLevel: def,
			MaxRepLevel: rep,
			TypeLength:  typeLen,
			Conv:        conv,
		}
		p.leaves++
		n := &Node{
			Name:    e.Name,
			Shape:   ShapeLeaf,
			FieldID: fid,
			Defined: def,
			Rep:     rep,
			Leaf:    lf,
		}
		lf.Node = n

		return n, nil
	}
	kids := numChildren(e)
	switch {
	case isList(e) && kids == 1 && p.i < len(p.elems) && repetition(&p.elems[p.i]) == format.Repeated:
		c := &p.elems[p.i]
		p.i++
		var elem *Node
		var err error
		if !c.NumChildren.Valid || numChildren(c) != 1 || c.Name == "array" || c.Name == e.Name+"_tuple" {
			elem, err = p.parseAs(c, def+1, rep+1)
		} else {
			elem, err = p.parse(def+1, rep+1)
		}
		if err != nil {
			return nil, err
		}

		return &Node{
			Name:     e.Name,
			Shape:    ShapeList,
			FieldID:  fieldIDOf(e),
			Defined:  def,
			Elem:     def + 1,
			Rep:      rep + 1,
			Children: []*Node{elem},
		}, nil
	case isMap(e) && kids == 1 && p.i < len(p.elems) && repetition(&p.elems[p.i]) == format.Repeated && numChildren(&p.elems[p.i]) >= 1:
		kv := &p.elems[p.i]
		p.i++
		n := &Node{
			Name:    e.Name,
			Shape:   ShapeMap,
			FieldID: fieldIDOf(e),
			Defined: def,
			Elem:    def + 1,
			Rep:     rep + 1,
		}
		for range numChildren(kv) {
			c, err := p.parse(def+1, rep+1)
			if err != nil {
				return nil, err
			}
			n.Children = append(n.Children, c)
		}
		switch len(n.Children) {
		case 1:
			n.Shape = ShapeList
		case 2:
		default:
			return nil, fmt.Errorf("%w: map %s has %d fields in its entries", ErrSchema, e.Name, len(n.Children))
		}
		if n.Shape == ShapeMap && n.Children[0].Shape != ShapeLeaf {
			return nil, fmt.Errorf("%w: map %s has non-primitive keys", ErrSchema, e.Name)
		}

		return n, nil
	}
	n := &Node{
		Name:    e.Name,
		Shape:   ShapeStruct,
		FieldID: fieldIDOf(e),
		Defined: def,
		Rep:     rep,
	}
	for range kids {
		c, err := p.parse(def, rep)
		if err != nil {
			return nil, err
		}
		n.Children = append(n.Children, c)
	}

	return n, nil
}

func fieldIDOf(e *format.SchemaElement) int32 {
	if e.FieldID > 0 {
		return e.FieldID
	}

	return -1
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
