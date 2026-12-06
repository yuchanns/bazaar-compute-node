package lualib

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/yuchanns/moelua"
)

// xmlElement is one element as bcn.xml sees it: name as written (prefix:local),
// attributes, child elements in document order, and its own character data.
type xmlElement struct {
	name     string
	attrs    map[string]string
	children []*xmlElement
	text     strings.Builder
}

func xmlFields() map[string]any {
	return map[string]any{
		"decode": moelua.GoFunc1(xmlDecode),
		"encode": moelua.GoFunc1(xmlEncode),
	}
}

func rawName(n xml.Name) string {
	if n.Space == "" {
		return n.Local
	}
	return n.Space + ":" + n.Local
}

func parseXML(src string) (*xmlElement, error) {
	dec := xml.NewDecoder(strings.NewReader(src))
	var root *xmlElement
	var stack []*xmlElement
	for {
		tok, err := dec.RawToken()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, err
		}
		switch t := tok.(type) {
		case xml.StartElement:
			if root != nil && len(stack) == 0 {
				return nil, errors.New("more than one root element")
			}
			if len(stack) == maxJSONDepth {
				return nil, errors.New("nesting too deep")
			}
			el := &xmlElement{name: rawName(t.Name), attrs: make(map[string]string, len(t.Attr))}
			for _, a := range t.Attr {
				el.attrs[rawName(a.Name)] = a.Value
			}
			if len(stack) > 0 {
				parent := stack[len(stack)-1]
				parent.children = append(parent.children, el)
			} else {
				root = el
			}
			stack = append(stack, el)
		case xml.EndElement:
			if len(stack) == 0 || stack[len(stack)-1].name != rawName(t.Name) {
				return nil, fmt.Errorf("unexpected end element </%s>", rawName(t.Name))
			}
			stack = stack[:len(stack)-1]
		case xml.CharData:
			if len(stack) > 0 {
				stack[len(stack)-1].text.Write(t)
			} else if len(bytes.TrimSpace(t)) > 0 {
				return nil, errors.New("character data outside the root element")
			}
		}
	}
	if root == nil {
		return nil, errors.New("no root element")
	}
	if len(stack) > 0 {
		return nil, fmt.Errorf("element <%s> is not closed", stack[len(stack)-1].name)
	}
	return root, nil
}

// xmlDecode parses one document into {name, attrs, children, text} tables.
func xmlDecode(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	src, err := ArgString(s, args, 0)
	if err != nil {
		return moelua.Nil(), err
	}
	root, err := parseXML(src)
	if err != nil {
		return moelua.Nil(), fmt.Errorf("bcn.xml.decode: %w", err)
	}
	return xmlToLua(s, root)
}

func xmlToLua(s *moelua.State, el *xmlElement) (moelua.Value, error) {
	tbl, err := s.TryNewTable(0, 4)
	if err != nil {
		return moelua.Nil(), err
	}
	pin := s.Pin(tbl.Value())
	defer pin.Release()
	set := func(name string, v moelua.Value, err error) error {
		if err != nil {
			return err
		}
		return tbl.SetString(name, v)
	}
	name, err := s.TryString(el.name)
	if err := set("name", name, err); err != nil {
		return moelua.Nil(), err
	}
	text, err := s.TryString(el.text.String())
	if err := set("text", text, err); err != nil {
		return moelua.Nil(), err
	}
	attrs, err := s.TryNewTable(0, len(el.attrs))
	if err := set("attrs", attrs.Value(), err); err != nil {
		return moelua.Nil(), err
	}
	for k, v := range el.attrs {
		key, err := s.TryString(k)
		if err != nil {
			return moelua.Nil(), err
		}
		keyPin := s.Pin(key)
		val, err := s.TryString(v)
		if err == nil {
			err = attrs.Set(key, val)
		}
		keyPin.Release()
		if err != nil {
			return moelua.Nil(), err
		}
	}
	children, err := s.TryNewTable(len(el.children), 0)
	if err := set("children", children.Value(), err); err != nil {
		return moelua.Nil(), err
	}
	if err := MarkArray(s, children); err != nil {
		return moelua.Nil(), err
	}
	for i, child := range el.children {
		v, err := xmlToLua(s, child)
		if err != nil {
			return moelua.Nil(), err
		}
		if err := children.SetInt(int64(i+1), v); err != nil {
			return moelua.Nil(), err
		}
	}
	return tbl.Value(), nil
}

// xmlEncode serializes an element table: attributes sorted by name, text before
// the children.
func xmlEncode(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	var buf bytes.Buffer
	enc := xml.NewEncoder(&buf)
	if err := encodeElement(s, enc, Arg(args, 0), 0); err != nil {
		return moelua.Nil(), fmt.Errorf("bcn.xml.encode: %w", err)
	}
	if err := enc.Flush(); err != nil {
		return moelua.Nil(), err
	}
	return s.TryString(buf.String())
}

func optionalString(s *moelua.State, v moelua.Value, what string) (string, error) {
	if v.IsNil() {
		return "", nil
	}
	if !v.IsString() {
		return "", fmt.Errorf("%s must be a string", what)
	}
	str, _ := s.ToString(v)
	return str, nil
}

func encodeElement(s *moelua.State, enc *xml.Encoder, v moelua.Value, depth int) error {
	if depth == maxJSONDepth {
		return errors.New("nesting too deep")
	}
	if !v.IsTable() {
		return fmt.Errorf("element must be a table, got a %s", v.TypeName())
	}
	el := s.TableOf(v)
	name, err := optionalString(s, el.GetString("name"), "name")
	if err != nil {
		return err
	}
	if name == "" {
		return errors.New("element name must be a nonempty string")
	}
	start := xml.StartElement{Name: xml.Name{Local: name}}
	if attrs := el.GetString("attrs"); !attrs.IsNil() {
		if !attrs.IsTable() {
			return errors.New("attrs must be a table")
		}
		err := s.TableOf(attrs).ForEach(func(k, val moelua.Value) error {
			key, err := optionalString(s, k, "attribute name")
			if err != nil {
				return err
			}
			value, err := optionalString(s, val, fmt.Sprintf("attribute %q", key))
			if err != nil {
				return err
			}
			start.Attr = append(start.Attr, xml.Attr{Name: xml.Name{Local: key}, Value: value})
			return nil
		})
		if err != nil {
			return err
		}
		slices.SortFunc(start.Attr, func(a, b xml.Attr) int { return strings.Compare(a.Name.Local, b.Name.Local) })
	}
	if err := enc.EncodeToken(start); err != nil {
		return err
	}
	text, err := optionalString(s, el.GetString("text"), "text")
	if err != nil {
		return err
	}
	if text != "" {
		if err := enc.EncodeToken(xml.CharData(text)); err != nil {
			return err
		}
	}
	if children := el.GetString("children"); !children.IsNil() {
		if !children.IsTable() {
			return errors.New("children must be a table")
		}
		list := s.TableOf(children)
		for i := int64(1); i <= list.Len(); i++ {
			if err := encodeElement(s, enc, list.GetInt(i), depth+1); err != nil {
				return err
			}
		}
	}
	return enc.EncodeToken(start.End())
}
