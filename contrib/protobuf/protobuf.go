// Package protobuf provides an optional protobuf codec for BCN Lua plugins.
package protobuf

import (
	"context"
	"fmt"
	"math"
	"strconv"

	"github.com/bufbuild/protocompile"
	"github.com/yuchanns/moelua"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/yuchanns/bazaar-compute-node/internal/lualib"
)

// ModuleName is the Lua require name registered by the embedding application.
const ModuleName = "bcn.protobuf"

// Load installs the codec in the calling VM. Inject it with bcn.WithLuaModule.
func Load(s *moelua.State, _ []moelua.Value) ([]moelua.Value, error) {
	module, err := lualib.Namespace(s, map[string]any{"compile": moelua.GoFunc1(protobufCompile)})
	if err != nil {
		return nil, err
	}
	return []moelua.Value{module}, nil
}

// protobufCompile compiles package-owned source strings once. The compiler never
// accesses the filesystem; wire handling is entirely google.golang.org/protobuf.
func protobufCompile(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
	v, err := lualib.ToGo(s, lualib.Arg(args, 0))
	if err != nil {
		return moelua.Nil(), err
	}
	src, ok := v.(map[string]any)
	if !ok {
		return moelua.Nil(), fmt.Errorf("protobuf.compile expects a source map")
	}
	sources := make(map[string]string, len(src))
	for name, value := range src {
		text, ok := value.(string)
		if !ok {
			return moelua.Nil(), fmt.Errorf("protobuf source %q must be a string", name)
		}
		sources[name] = text
	}
	entry, err := lualib.ArgString(s, args, 1)
	if err != nil {
		return moelua.Nil(), err
	}
	compiler := protocompile.Compiler{Resolver: protocompile.WithStandardImports(&protocompile.SourceResolver{Accessor: protocompile.SourceAccessorFromMap(sources)})}
	files, err := compiler.Compile(context.Background(), entry)
	if err != nil {
		return moelua.Nil(), err
	}
	registry := new(protoregistry.Files)
	var register func(protoreflect.FileDescriptor) error
	register = func(f protoreflect.FileDescriptor) error {
		if _, err := registry.FindFileByPath(f.Path()); err == nil {
			return nil
		}
		for i := 0; i < f.Imports().Len(); i++ {
			if err := register(f.Imports().Get(i).FileDescriptor); err != nil {
				return err
			}
		}
		return registry.RegisterFile(f)
	}
	for _, file := range files {
		if err := register(file); err != nil {
			return moelua.Nil(), err
		}
	}
	message := func(s *moelua.State, args []moelua.Value) (*dynamicpb.Message, error) {
		name, err := lualib.ArgString(s, args, 0)
		if err != nil {
			return nil, err
		}
		d, err := registry.FindDescriptorByName(protoreflect.FullName(name))
		if err != nil {
			return nil, err
		}
		md, ok := d.(protoreflect.MessageDescriptor)
		if !ok {
			return nil, fmt.Errorf("%s is not a message", name)
		}
		return dynamicpb.NewMessage(md), nil
	}
	return lualib.Namespace(s, map[string]any{
		"encode": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
			m, err := message(s, args)
			if err != nil {
				return moelua.Nil(), err
			}
			if err := fillProto(s, m, lualib.Arg(args, 1), 0); err != nil {
				return moelua.Nil(), err
			}
			data, err := (proto.MarshalOptions{Deterministic: true}).Marshal(m)
			if err != nil {
				return moelua.Nil(), err
			}
			return s.NewString(string(data))
		}),
		"decode": moelua.GoFunc1(func(s *moelua.State, args []moelua.Value) (moelua.Value, error) {
			m, err := message(s, args)
			if err != nil {
				return moelua.Nil(), err
			}
			data, err := lualib.ArgString(s, args, 1)
			if err != nil {
				return moelua.Nil(), err
			}
			if err := proto.Unmarshal([]byte(data), m); err != nil {
				return moelua.Nil(), err
			}
			return readProto(s, m)
		}),
	})
}

func fillProto(s *moelua.State, m protoreflect.Message, value moelua.Value, depth int) error {
	if !value.IsTable() {
		return fmt.Errorf("protobuf: expected message table")
	}
	if depth > protowire.DefaultRecursionLimit {
		return fmt.Errorf("protobuf: recursion limit exceeded")
	}
	return s.TableOf(value).ForEach(func(key, value moelua.Value) error {
		name, err := lualib.ArgString(s, []moelua.Value{key}, 0)
		if err != nil {
			return err
		}
		f := m.Descriptor().Fields().ByName(protoreflect.Name(name))
		if f == nil {
			return fmt.Errorf("protobuf: unknown field %s.%s", m.Descriptor().FullName(), name)
		}
		if oneof := f.ContainingOneof(); oneof != nil && m.WhichOneof(oneof) != nil {
			return fmt.Errorf("protobuf: multiple values for oneof %s", oneof.FullName())
		}
		if f.IsMap() {
			if !value.IsTable() {
				return fmt.Errorf("protobuf: %s must be a table", name)
			}
			dst := m.Mutable(f).Map()
			return s.TableOf(value).ForEach(func(k, v moelua.Value) error {
				pk, err := protoValue(s, f.MapKey(), k, depth+1)
				if err != nil {
					return err
				}
				pv, err := protoValue(s, f.MapValue(), v, depth+1)
				if err != nil {
					return err
				}
				dst.Set(pk.MapKey(), pv)
				return nil
			})
		}
		if f.IsList() {
			if !value.IsTable() {
				return fmt.Errorf("protobuf: %s must be a list", name)
			}
			dst, src := m.Mutable(f).List(), s.TableOf(value)
			for i, n := int64(1), src.Len(); i <= n; i++ {
				v, err := protoValue(s, f, src.GetInt(i), depth+1)
				if err != nil {
					return err
				}
				dst.Append(v)
			}
			return nil
		}
		v, err := protoValue(s, f, value, depth+1)
		if err != nil {
			return err
		}
		m.Set(f, v)
		return nil
	})
}

func protoValue(s *moelua.State, f protoreflect.FieldDescriptor, v moelua.Value, depth int) (protoreflect.Value, error) {
	errType := fmt.Errorf("protobuf: invalid %s value for %s", v.TypeName(), f.FullName())
	switch f.Kind() {
	case protoreflect.MessageKind, protoreflect.GroupKind:
		m := dynamicpb.NewMessage(f.Message())
		err := fillProto(s, m, v, depth)
		return protoreflect.ValueOfMessage(m), err
	case protoreflect.StringKind, protoreflect.BytesKind:
		str, err := lualib.ArgString(s, []moelua.Value{v}, 0)
		if err != nil {
			return protoreflect.Value{}, err
		}
		if f.Kind() == protoreflect.BytesKind {
			return protoreflect.ValueOfBytes([]byte(str)), nil
		}
		return protoreflect.ValueOfString(str), nil
	case protoreflect.BoolKind:
		if v.IsBool() {
			return protoreflect.ValueOfBool(v.IsTrue()), nil
		}
	case protoreflect.FloatKind, protoreflect.DoubleKind:
		if v.IsNumber() {
			n := v.Float()
			if v.IsInt() {
				n = float64(v.Int())
			}
			if f.Kind() == protoreflect.FloatKind {
				return protoreflect.ValueOfFloat32(float32(n)), nil
			}
			return protoreflect.ValueOfFloat64(n), nil
		}
	case protoreflect.EnumKind:
		if v.IsString() {
			text, _ := s.ToString(v)
			if e := f.Enum().Values().ByName(protoreflect.Name(text)); e != nil {
				return protoreflect.ValueOfEnum(e.Number()), nil
			}
		}
		if v.IsInt() && v.Int() >= math.MinInt32 && v.Int() <= math.MaxInt32 {
			return protoreflect.ValueOfEnum(protoreflect.EnumNumber(v.Int())), nil
		}
	case protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		if v.IsString() {
			text, _ := s.ToString(v)
			n, err := strconv.ParseUint(text, 10, 64)
			return protoreflect.ValueOfUint64(n), err
		}
		if v.IsInt() && v.Int() >= 0 {
			return protoreflect.ValueOfUint64(uint64(v.Int())), nil
		}
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind:
		if v.IsInt() && v.Int() >= 0 && v.Int() <= math.MaxUint32 {
			return protoreflect.ValueOfUint32(uint32(v.Int())), nil
		}
	case protoreflect.Int64Kind, protoreflect.Sint64Kind, protoreflect.Sfixed64Kind:
		if v.IsInt() {
			return protoreflect.ValueOfInt64(v.Int()), nil
		}
	case protoreflect.Int32Kind, protoreflect.Sint32Kind, protoreflect.Sfixed32Kind:
		if v.IsInt() && v.Int() >= math.MinInt32 && v.Int() <= math.MaxInt32 {
			return protoreflect.ValueOfInt32(int32(v.Int())), nil
		}
	}
	return protoreflect.Value{}, errType
}

func readProto(s *moelua.State, m protoreflect.Message) (moelua.Value, error) {
	t, err := s.NewTable(0, m.Descriptor().Fields().Len())
	if err != nil {
		return moelua.Nil(), err
	}
	pin, err := s.Pin(t.Value())
	if err != nil {
		return moelua.Nil(), err
	}
	defer pin.Release()
	m.Range(func(f protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		var value moelua.Value
		switch {
		case f.IsList():
			lst := v.List()
			n := lst.Len()
			var list *moelua.Table
			list, err = s.NewTable(n, 0)
			if err != nil {
				return false
			}
			var listPin *moelua.Handle
			listPin, err = s.Pin(list.Value())
			if err != nil {
				return false
			}
			defer listPin.Release()
			err = lualib.MarkArray(s, list)
			if err != nil {
				return false
			}
			for i := 0; i < n; i++ {
				value, err = readProtoValue(s, f, lst.Get(i))
				if err != nil {
					return false
				}
				err = list.SetInt(int64(i+1), value)
				if err != nil {
					return false
				}
			}
			value = list.Value()
		case f.IsMap():
			mp := v.Map()
			var dst *moelua.Table
			dst, err = s.NewTable(0, mp.Len())
			if err != nil {
				return false
			}
			var mapPin *moelua.Handle
			mapPin, err = s.Pin(dst.Value())
			if err != nil {
				return false
			}
			defer mapPin.Release()
			stringKeys := f.MapKey().Kind() == protoreflect.StringKind
			mp.Range(func(k protoreflect.MapKey, v protoreflect.Value) bool {
				if stringKeys {
					value, err = readProtoValue(s, f.MapValue(), v)
					if err == nil {
						err = dst.SetString(k.String(), value)
					}
					return err == nil
				}
				var key moelua.Value
				key, err = readProtoValue(s, f.MapKey(), k.Value())
				if err != nil {
					return false
				}
				var keyPin *moelua.Handle
				keyPin, err = s.Pin(key)
				if err != nil {
					return false
				}
				defer keyPin.Release()
				value, err = readProtoValue(s, f.MapValue(), v)
				if err == nil {
					err = dst.Set(key, value)
				}
				return err == nil
			})
			value = dst.Value()
		default:
			value, err = readProtoValue(s, f, v)
		}
		if err == nil {
			err = t.SetString(string(f.Name()), value)
		}
		return err == nil
	})
	return t.Value(), err
}

func readProtoValue(s *moelua.State, f protoreflect.FieldDescriptor, v protoreflect.Value) (moelua.Value, error) {
	switch f.Kind() {
	case protoreflect.MessageKind, protoreflect.GroupKind:
		return readProto(s, v.Message())
	case protoreflect.BytesKind:
		return s.NewString(string(v.Bytes()))
	case protoreflect.StringKind:
		return s.NewString(v.String())
	case protoreflect.BoolKind:
		return moelua.Bool(v.Bool()), nil
	case protoreflect.FloatKind, protoreflect.DoubleKind:
		return moelua.Float(v.Float()), nil
	case protoreflect.EnumKind:
		return moelua.Int(int64(v.Enum())), nil
	case protoreflect.Uint32Kind, protoreflect.Fixed32Kind, protoreflect.Uint64Kind, protoreflect.Fixed64Kind:
		if v.Uint() > math.MaxInt64 {
			return s.NewString(strconv.FormatUint(v.Uint(), 10))
		}
		return moelua.Int(int64(v.Uint())), nil
	default:
		return moelua.Int(v.Int()), nil
	}
}
