package broker

import (
	"encoding/json"
	"errors"
	"fmt"
)

// CodecType represents the serialization format used for message encoding.
type CodecType byte

// UnmarshalText implements encoding.TextUnmarshaler for parsing codec type from config files.
func (c *CodecType) UnmarshalText(text []byte) error {
	switch string(text) {
	case "json":
		*c = CodecJSON
		return nil
	default:
		return fmt.Errorf("%w: %s", ErrUnknownCodecType, string(text))
	}
}

// Codec type constants define magic bytes for format detection.
const (
	CodecJSON     CodecType = 0x01
	CodecProtobuf CodecType = 0x02
)

var codecs = map[CodecType]Codec{
	CodecJSON: &JSONCodec{},
}

// Codec defines the interface for message serialization.
// Implementations work with raw bytes, allowing flexibility for compression,
// encryption, or format conversion.
type Codec interface {
	Marshal(data []byte) ([]byte, error)
	Unmarshal(data []byte) ([]byte, error)
	Type() CodecType
}

// NewCodec returns a codec instance for the specified type.
func NewCodec(t CodecType) (Codec, error) {
	codec, ok := codecs[t]
	if !ok {
		return nil, ErrUnknownCodecType
	}
	return codec, nil
}

func addCodecByte(codec CodecType, data []byte) []byte {
	return append([]byte{byte(codec)}, data...)
}

func readCodecByte(data []byte) (byte, []byte, error) {
	if len(data) == 0 {
		return 0, nil, errors.New("empty data")
	}
	return data[0], data[1:], nil
}

// Marshal serializes a Message for brokers without native header support (e.g., Redis Pub/Sub).
// It encodes the entire message structure and prepends a magic byte for format detection.
func Marshal(msg *Message, codec Codec) ([]byte, error) {
	data, err := json.Marshal(msg)
	if err != nil {
		return nil, err
	}

	encoded, err := codec.Marshal(data)
	if err != nil {
		return nil, err
	}

	return addCodecByte(codec.Type(), encoded), nil
}

// Unmarshal deserializes a Message with automatic format detection via magic byte.
// Used by brokers without native header support (e.g., Redis Pub/Sub).
func Unmarshal(data []byte) (*Message, error) {
	codecType, data, err := readCodecByte(data)
	if err != nil {
		return nil, err
	}
	codec := codecs[CodecType(codecType)]
	if codec == nil {
		return nil, ErrUnknownCodecType
	}

	decoded, err := codec.Unmarshal(data)
	if err != nil {
		return nil, err
	}

	var msg Message
	err = json.Unmarshal(decoded, &msg)
	return &msg, err
}

// UnmarshalBody deserializes message body for brokers with native header support (e.g., Kafka).
// The codec type is provided explicitly via broker headers, no magic byte detection needed.
func UnmarshalBody(body []byte, codec Codec) ([]byte, error) {
	return codec.Unmarshal(body)
}

// MarshalBody serializes message body for brokers with native header support (e.g., Kafka).
// Headers are transmitted separately, so no magic byte is added.
func MarshalBody(body []byte, codec Codec) ([]byte, error) {
	return codec.Marshal(body)
}

// JSONCodec implements Codec for JSON serialization.
// Since messages are already JSON-encoded, it acts as a pass-through.
type JSONCodec struct{}

// Marshal returns the data as-is since the input is already JSON-encoded.
func (c *JSONCodec) Marshal(data []byte) ([]byte, error) {
	return data, nil
}

// Unmarshal returns the data as-is since it is already valid JSON.
func (c *JSONCodec) Unmarshal(data []byte) ([]byte, error) {
	return data, nil
}

// Type returns CodecJSON.
func (c *JSONCodec) Type() CodecType {
	return CodecJSON
}
