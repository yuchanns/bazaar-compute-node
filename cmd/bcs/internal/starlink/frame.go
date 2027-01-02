package starlink

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"

	"google.golang.org/protobuf/encoding/protowire"
)

const (
	ProtocolVersion   = 2
	Subprotocol       = "starlink.v2"
	ChunkBytes        = 256 * 1024
	MaxMessageBytes   = 2 * 1024 * 1024
	MaxAssembledBytes = 12 * 1024 * 1024
	DefaultMaxInflight = 16
)

type FrameKind uint32

const (
	KindUnspecified FrameKind = 0
	KindHello       FrameKind = 1
	KindHelloAck    FrameKind = 2
	KindRPCRequest  FrameKind = 3
	KindRPCResponse FrameKind = 4
	KindRPCCancel   FrameKind = 5
	KindStreamChunk FrameKind = 6
	KindEventBatch  FrameKind = 7
	KindEventAck    FrameKind = 8
	KindSubscribe   FrameKind = 9
	KindLiveEvent   FrameKind = 10
	KindGoAway      FrameKind = 11
)

// Frame matches starlink.v2.Frame from open-bazaar/plugin-bridge-starlink/protocol.lua byte-for-byte.
type Frame struct {
	Version      uint32
	Kind         FrameKind
	ID           uint64
	Gen          uint64
	ChunkIndex   uint32
	EOF          bool
	Service      string
	Method       string
	Payload      []byte
	KwargsJSON   []byte
	TimeoutMs    uint32
	ErrorType    string
	ErrorMessage string
	RunID        string
	SeqStart     uint64
	SeqEnd       uint64
	DroppedCount uint64
	Items        [][]byte
	ContentType  string
	TotalBytes   uint64
	MetaJSON     string
}

// EncodeFrame serializes f in proto3 wire format.
func EncodeFrame(f *Frame) []byte {
	var b []byte
	ver := f.Version
	if ver == 0 {
		ver = ProtocolVersion
	}
	b = protowire.AppendTag(b, 1, protowire.VarintType)
	b = protowire.AppendVarint(b, uint64(ver))

	if f.Kind != 0 {
		b = protowire.AppendTag(b, 2, protowire.VarintType)
		b = protowire.AppendVarint(b, uint64(f.Kind))
	}
	if f.ID != 0 {
		b = protowire.AppendTag(b, 3, protowire.VarintType)
		b = protowire.AppendVarint(b, f.ID)
	}
	if f.Gen != 0 {
		b = protowire.AppendTag(b, 4, protowire.VarintType)
		b = protowire.AppendVarint(b, f.Gen)
	}
	if f.ChunkIndex != 0 {
		b = protowire.AppendTag(b, 5, protowire.VarintType)
		b = protowire.AppendVarint(b, uint64(f.ChunkIndex))
	}
	if f.EOF {
		b = protowire.AppendTag(b, 6, protowire.VarintType)
		b = protowire.AppendVarint(b, 1)
	}
	if f.Service != "" {
		b = protowire.AppendTag(b, 7, protowire.BytesType)
		b = protowire.AppendString(b, f.Service)
	}
	if f.Method != "" {
		b = protowire.AppendTag(b, 8, protowire.BytesType)
		b = protowire.AppendString(b, f.Method)
	}
	if len(f.Payload) > 0 {
		b = protowire.AppendTag(b, 9, protowire.BytesType)
		b = protowire.AppendBytes(b, f.Payload)
	}
	if len(f.KwargsJSON) > 0 {
		b = protowire.AppendTag(b, 10, protowire.BytesType)
		b = protowire.AppendBytes(b, f.KwargsJSON)
	}
	if f.TimeoutMs != 0 {
		b = protowire.AppendTag(b, 11, protowire.VarintType)
		b = protowire.AppendVarint(b, uint64(f.TimeoutMs))
	}
	if f.ErrorType != "" {
		b = protowire.AppendTag(b, 12, protowire.BytesType)
		b = protowire.AppendString(b, f.ErrorType)
	}
	if f.ErrorMessage != "" {
		b = protowire.AppendTag(b, 13, protowire.BytesType)
		b = protowire.AppendString(b, f.ErrorMessage)
	}
	if f.RunID != "" {
		b = protowire.AppendTag(b, 14, protowire.BytesType)
		b = protowire.AppendString(b, f.RunID)
	}
	if f.SeqStart != 0 {
		b = protowire.AppendTag(b, 15, protowire.VarintType)
		b = protowire.AppendVarint(b, f.SeqStart)
	}
	if f.SeqEnd != 0 {
		b = protowire.AppendTag(b, 16, protowire.VarintType)
		b = protowire.AppendVarint(b, f.SeqEnd)
	}
	if f.DroppedCount != 0 {
		b = protowire.AppendTag(b, 17, protowire.VarintType)
		b = protowire.AppendVarint(b, f.DroppedCount)
	}
	for _, item := range f.Items {
		b = protowire.AppendTag(b, 18, protowire.BytesType)
		b = protowire.AppendBytes(b, item)
	}
	if f.ContentType != "" {
		b = protowire.AppendTag(b, 19, protowire.BytesType)
		b = protowire.AppendString(b, f.ContentType)
	}
	if f.TotalBytes != 0 {
		b = protowire.AppendTag(b, 20, protowire.VarintType)
		b = protowire.AppendVarint(b, f.TotalBytes)
	}
	if f.MetaJSON != "" {
		b = protowire.AppendTag(b, 21, protowire.BytesType)
		b = protowire.AppendString(b, f.MetaJSON)
	}
	return b
}

// DecodeFrame parses a proto3 starlink.v2.Frame from raw bytes.
func DecodeFrame(b []byte) (*Frame, error) {
	f := &Frame{}
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return nil, protowire.ParseError(n)
		}
		b = b[n:]

		var consumed int
		switch num {
		case 1:
			if typ != protowire.VarintType {
				return nil, fmt.Errorf("field 1 wrong wire type %d", typ)
			}
			v, m := protowire.ConsumeVarint(b)
			consumed = m
			f.Version = uint32(v)
		case 2:
			if typ != protowire.VarintType {
				return nil, fmt.Errorf("field 2 wrong wire type %d", typ)
			}
			v, m := protowire.ConsumeVarint(b)
			consumed = m
			f.Kind = FrameKind(v)
		case 3:
			if typ != protowire.VarintType {
				return nil, fmt.Errorf("field 3 wrong wire type %d", typ)
			}
			v, m := protowire.ConsumeVarint(b)
			consumed = m
			f.ID = v
		case 4:
			if typ != protowire.VarintType {
				return nil, fmt.Errorf("field 4 wrong wire type %d", typ)
			}
			v, m := protowire.ConsumeVarint(b)
			consumed = m
			f.Gen = v
		case 5:
			if typ != protowire.VarintType {
				return nil, fmt.Errorf("field 5 wrong wire type %d", typ)
			}
			v, m := protowire.ConsumeVarint(b)
			consumed = m
			f.ChunkIndex = uint32(v)
		case 6:
			if typ != protowire.VarintType {
				return nil, fmt.Errorf("field 6 wrong wire type %d", typ)
			}
			v, m := protowire.ConsumeVarint(b)
			consumed = m
			f.EOF = v != 0
		case 7:
			if typ != protowire.BytesType {
				return nil, fmt.Errorf("field 7 wrong wire type %d", typ)
			}
			v, m := protowire.ConsumeString(b)
			consumed = m
			f.Service = v
		case 8:
			if typ != protowire.BytesType {
				return nil, fmt.Errorf("field 8 wrong wire type %d", typ)
			}
			v, m := protowire.ConsumeString(b)
			consumed = m
			f.Method = v
		case 9:
			if typ != protowire.BytesType {
				return nil, fmt.Errorf("field 9 wrong wire type %d", typ)
			}
			v, m := protowire.ConsumeBytes(b)
			consumed = m
			if m >= 0 {
				cp := make([]byte, len(v))
				copy(cp, v)
				f.Payload = cp
			}
		case 10:
			if typ != protowire.BytesType {
				return nil, fmt.Errorf("field 10 wrong wire type %d", typ)
			}
			v, m := protowire.ConsumeBytes(b)
			consumed = m
			if m >= 0 {
				cp := make([]byte, len(v))
				copy(cp, v)
				f.KwargsJSON = cp
			}
		case 11:
			if typ != protowire.VarintType {
				return nil, fmt.Errorf("field 11 wrong wire type %d", typ)
			}
			v, m := protowire.ConsumeVarint(b)
			consumed = m
			f.TimeoutMs = uint32(v)
		case 12:
			if typ != protowire.BytesType {
				return nil, fmt.Errorf("field 12 wrong wire type %d", typ)
			}
			v, m := protowire.ConsumeString(b)
			consumed = m
			f.ErrorType = v
		case 13:
			if typ != protowire.BytesType {
				return nil, fmt.Errorf("field 13 wrong wire type %d", typ)
			}
			v, m := protowire.ConsumeString(b)
			consumed = m
			f.ErrorMessage = v
		case 14:
			if typ != protowire.BytesType {
				return nil, fmt.Errorf("field 14 wrong wire type %d", typ)
			}
			v, m := protowire.ConsumeString(b)
			consumed = m
			f.RunID = v
		case 15:
			if typ != protowire.VarintType {
				return nil, fmt.Errorf("field 15 wrong wire type %d", typ)
			}
			v, m := protowire.ConsumeVarint(b)
			consumed = m
			f.SeqStart = v
		case 16:
			if typ != protowire.VarintType {
				return nil, fmt.Errorf("field 16 wrong wire type %d", typ)
			}
			v, m := protowire.ConsumeVarint(b)
			consumed = m
			f.SeqEnd = v
		case 17:
			if typ != protowire.VarintType {
				return nil, fmt.Errorf("field 17 wrong wire type %d", typ)
			}
			v, m := protowire.ConsumeVarint(b)
			consumed = m
			f.DroppedCount = v
		case 18:
			if typ != protowire.BytesType {
				return nil, fmt.Errorf("field 18 wrong wire type %d", typ)
			}
			v, m := protowire.ConsumeBytes(b)
			consumed = m
			if m >= 0 {
				cp := make([]byte, len(v))
				copy(cp, v)
				f.Items = append(f.Items, cp)
			}
		case 19:
			if typ != protowire.BytesType {
				return nil, fmt.Errorf("field 19 wrong wire type %d", typ)
			}
			v, m := protowire.ConsumeString(b)
			consumed = m
			f.ContentType = v
		case 20:
			if typ != protowire.VarintType {
				return nil, fmt.Errorf("field 20 wrong wire type %d", typ)
			}
			v, m := protowire.ConsumeVarint(b)
			consumed = m
			f.TotalBytes = v
		case 21:
			if typ != protowire.BytesType {
				return nil, fmt.Errorf("field 21 wrong wire type %d", typ)
			}
			v, m := protowire.ConsumeString(b)
			consumed = m
			f.MetaJSON = v
		default:
			consumed = protowire.ConsumeFieldValue(num, typ, b)
		}
		if consumed < 0 {
			return nil, protowire.ParseError(consumed)
		}
		b = b[consumed:]
	}
	return f, nil
}

// RemoteError represents an RPC failure returned by a connected BCN node or bridge actor.
type RemoteError struct {
	Type    string
	Message string
}

func (e *RemoteError) Error() string {
	if e.Type == "" {
		return e.Message
	}
	return e.Type + ": " + e.Message
}

var (
	ErrOffline        = errors.New("computer is offline")
	ErrPayloadTooBig  = errors.New("rpc payload exceeds assembled limit")
	ErrStreamAborted  = errors.New("stream aborted")
)

// UnwrapRPCResult decodes BCN's .ipc JSON wire envelope {"kind":"result","value":...}
// or {"kind":"error","type":...,"message":...}.
func UnwrapRPCResult(raw []byte, dst any) error {
	if len(raw) == 0 {
		return nil
	}
	var env struct {
		Kind    string         `json:"kind"`
		Value   jsontext.Value `json:"value"`
		Type    string         `json:"type"`
		Message string         `json:"message"`
	}
	if err := json.Unmarshal(raw, &env); err != nil {
		return fmt.Errorf("decode rpc envelope: %w", err)
	}
	if env.Kind == "error" {
		return &RemoteError{Type: env.Type, Message: env.Message}
	}
	if dst == nil || len(env.Value) == 0 || string(env.Value) == "null" {
		return nil
	}
	return json.Unmarshal(env.Value, dst)
}
