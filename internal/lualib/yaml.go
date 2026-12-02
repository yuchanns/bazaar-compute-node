package lualib

import (
	"errors"
	"fmt"
	"io"
	"strings"

	"github.com/yuchanns/moelua"
	"go.yaml.in/yaml/v3"
)

const (
	maxYAMLDepth = 64
	maxYAMLNodes = 65536
)

func yamlDecode(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	str, err := ArgString(s, args, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	dec := yaml.NewDecoder(strings.NewReader(str))
	var doc yaml.Node
	if err := dec.Decode(&doc); err != nil {
		if errors.Is(err, io.EOF) {
			return moelua.Nil(), nil
		}
		return moelua.Nil(), fmt.Errorf("bcn.yaml.decode: %w", err)
	}
	var extra yaml.Node
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		if err == nil {
			return moelua.Nil(), errors.New("bcn.yaml.decode: multiple YAML documents are not supported")
		}
		return moelua.Nil(), fmt.Errorf("bcn.yaml.decode: %w", err)
	}
	if doc.Kind == 0 || len(doc.Content) == 0 {
		return moelua.Nil(), nil
	}
	conv := yamlConverter{s: s}
	return conv.node(doc.Content[0], 0)
}

type yamlConverter struct {
	s     *moelua.State
	nodes int
}

func (c *yamlConverter) step(depth int) error {
	if depth > maxYAMLDepth {
		return errors.New("bcn.yaml.decode: nesting too deep")
	}
	c.nodes++
	if c.nodes > maxYAMLNodes {
		return errors.New("bcn.yaml.decode: document exceeds node limit")
	}
	return nil
}

func (c *yamlConverter) node(n *yaml.Node, depth int) (moelua.Value, error) {
	if err := c.step(depth); err != nil {
		return moelua.Nil(), err
	}
	if n == nil {
		return NullValue(c.s)
	}
	switch n.Kind {
	case yaml.DocumentNode:
		if len(n.Content) == 0 {
			return moelua.Nil(), nil
		}
		return c.node(n.Content[0], depth+1)
	case yaml.AliasNode:
		if n.Alias == nil {
			return NullValue(c.s)
		}
		return c.node(n.Alias, depth+1)
	case yaml.SequenceNode:
		return c.sequence(n, depth)
	case yaml.MappingNode:
		return c.mapping(n, depth)
	case yaml.ScalarNode:
		return c.scalar(n)
	default:
		return moelua.Nil(), fmt.Errorf("bcn.yaml.decode: unsupported node kind %d", n.Kind)
	}
}

func (c *yamlConverter) sequence(n *yaml.Node, depth int) (moelua.Value, error) {
	tbl, err := c.s.TryNewTable(len(n.Content), 0)
	if err != nil {
		return moelua.Nil(), err
	}
	pin := c.s.Pin(tbl.Value())
	defer pin.Release()
	if err := MarkArray(c.s, tbl); err != nil {
		return moelua.Nil(), err
	}
	for i, child := range n.Content {
		v, err := c.node(child, depth+1)
		if err != nil {
			return moelua.Nil(), err
		}
		if err := tbl.SetInt(int64(i+1), v); err != nil {
			return moelua.Nil(), err
		}
	}
	return tbl.Value(), nil
}

func (c *yamlConverter) mappingKey(n *yaml.Node, depth int) (string, error) {
	for n != nil && n.Kind == yaml.AliasNode {
		if err := c.step(depth); err != nil {
			return "", err
		}
		depth++
		n = n.Alias
	}
	if n == nil || n.Kind != yaml.ScalarNode || n.ShortTag() == "!!null" {
		return "", errors.New("bcn.yaml.decode: mapping key must be a non-null scalar")
	}
	if n.ShortTag() == "!!binary" {
		var raw []byte
		if err := n.Decode(&raw); err != nil {
			return "", fmt.Errorf("bcn.yaml.decode: %w", err)
		}
		return string(raw), nil
	}
	return n.Value, nil
}

func (c *yamlConverter) mapping(n *yaml.Node, depth int) (moelua.Value, error) {
	tbl, err := c.s.TryNewTable(0, len(n.Content)/2)
	if err != nil {
		return moelua.Nil(), err
	}
	pin := c.s.Pin(tbl.Value())
	defer pin.Release()
	seen := make(map[string]struct{}, len(n.Content)/2)
	if err := c.populateMapping(tbl, seen, n, depth, false); err != nil {
		return moelua.Nil(), err
	}
	return tbl.Value(), nil
}

func (c *yamlConverter) populateMapping(tbl *moelua.Table, seen map[string]struct{}, n *yaml.Node, depth int, merging bool) error {
	var merges []*yaml.Node
	for i := 0; i+1 < len(n.Content); i += 2 {
		kNode, vNode := n.Content[i], n.Content[i+1]
		if kNode.Kind == yaml.ScalarNode && kNode.ShortTag() == "!!merge" {
			merges = append(merges, vNode)
			continue
		}
		keyStr, err := c.mappingKey(kNode, depth+1)
		if err != nil {
			return err
		}
		if _, exists := seen[keyStr]; exists {
			if merging {
				continue
			}
			return fmt.Errorf("bcn.yaml.decode: duplicate mapping key %q", keyStr)
		}
		seen[keyStr] = struct{}{}
		key, err := c.s.TryString(keyStr)
		if err != nil {
			return err
		}
		keyPin := c.s.Pin(key)
		val, err := c.node(vNode, depth+1)
		if err == nil {
			err = tbl.Set(key, val)
		}
		keyPin.Release()
		if err != nil {
			return err
		}
	}
	for _, target := range merges {
		if err := c.applyMerge(tbl, seen, target, depth+1); err != nil {
			return err
		}
	}
	return nil
}

func (c *yamlConverter) applyMerge(tbl *moelua.Table, seen map[string]struct{}, target *yaml.Node, depth int) error {
	if err := c.step(depth); err != nil {
		return err
	}
	for target != nil && target.Kind == yaml.AliasNode {
		if err := c.step(depth); err != nil {
			return err
		}
		depth++
		target = target.Alias
	}
	if target == nil {
		return errors.New("bcn.yaml.decode: merge value must be a mapping or sequence of mappings")
	}
	switch target.Kind {
	case yaml.MappingNode:
		return c.populateMapping(tbl, seen, target, depth+1, true)
	case yaml.SequenceNode:
		for _, item := range target.Content {
			elem := item
			d := depth + 1
			for elem != nil && elem.Kind == yaml.AliasNode {
				if err := c.step(d); err != nil {
					return err
				}
				d++
				elem = elem.Alias
			}
			if elem == nil || elem.Kind != yaml.MappingNode {
				return errors.New("bcn.yaml.decode: merge sequence elements must be mappings")
			}
			if err := c.populateMapping(tbl, seen, elem, d+1, true); err != nil {
				return err
			}
		}
		return nil
	default:
		return errors.New("bcn.yaml.decode: merge value must be a mapping or sequence of mappings")
	}
}

func (c *yamlConverter) scalar(n *yaml.Node) (moelua.Value, error) {
	switch n.ShortTag() {
	case "!!null":
		return NullValue(c.s)
	case "!!bool":
		var b bool
		if err := n.Decode(&b); err != nil {
			return moelua.Nil(), fmt.Errorf("bcn.yaml.decode: %w", err)
		}
		return moelua.Bool(b), nil
	case "!!int":
		var i int64
		if err := n.Decode(&i); err == nil {
			return moelua.Int(i), nil
		}
		var f float64
		if err := n.Decode(&f); err != nil {
			return moelua.Nil(), fmt.Errorf("bcn.yaml.decode: %w", err)
		}
		return moelua.Float(f), nil
	case "!!float":
		var f float64
		if err := n.Decode(&f); err != nil {
			return moelua.Nil(), fmt.Errorf("bcn.yaml.decode: %w", err)
		}
		return moelua.Float(f), nil
	case "!!binary":
		var raw []byte
		if err := n.Decode(&raw); err != nil {
			return moelua.Nil(), fmt.Errorf("bcn.yaml.decode: %w", err)
		}
		return c.s.TryString(string(raw))
	default:
		return c.s.TryString(n.Value)
	}
}
