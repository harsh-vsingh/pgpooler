package protocol

import (
	"encoding/binary"
	"fmt"
)

type Decoder struct {
	data []byte
	pos  int
}

func NewDecoder(payload []byte) *Decoder {
	return &Decoder{data: payload}
}

func (d *Decoder) Remaining() int {
	return len(d.data) - d.pos
}

func (d *Decoder) Done() bool {
	return d.pos == len(d.data)
}

func (d *Decoder) Bytes(n int) ([]byte, error) {
	if n < 0 || n > d.Remaining() {
		return nil, fmt.Errorf("%w: need %d bytes, have %d", ErrMalformedPayload, n, d.Remaining())
	}
	b := append([]byte(nil), d.data[d.pos:d.pos+n]...)
	d.pos += n
	return b, nil
}

func (d *Decoder) Uint8() (uint8, error) {
	b, err := d.Bytes(1)
	if err != nil {
		return 0, err
	}
	return b[0], nil
}

func (d *Decoder) Uint16() (uint16, error) {
	b, err := d.Bytes(2)
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint16(b), nil
}

func (d *Decoder) Int16() (int16, error) {
	v, err := d.Uint16()
	if err != nil {
		return 0, err
	}
	return int16(v), err

}
func (d *Decoder) Uint32() (uint32, error) {
	b, err := d.Bytes(4)
	if err != nil {
		return 0, err
	}
	return binary.BigEndian.Uint32(b), nil
}

func (d *Decoder) Int32() (int32, error) {
	v, err := d.Uint32()
	if err != nil {
		return 0, err
	}
	return int32(v), err
}

func (d *Decoder) CString() (string, error) {
	for i := d.pos; i < len(d.data); i++ {
		if d.data[i] == 0 {
			s := string(d.data[d.pos:i])
			d.pos = i + 1
			return s, nil
		}
	}
	return "", fmt.Errorf("%w: unterminated string", ErrMalformedPayload)
}

func requireDone(d *Decoder) error {
	if !d.Done() {
		return fmt.Errorf("%w: %d trailing bytes", ErrMalformedPayload, d.Remaining())
	}
	return nil
}

type Query struct {
	SQL string
}

func DecodeQuery(payload []byte) (Query, error) {
	d := NewDecoder(payload)
	sql, err := d.CString()
	if err != nil {
		return Query{}, err
	}
	if err := requireDone(d); err != nil {
		return Query{}, err
	}
	return Query{SQL: sql}, nil
}

type Parse struct {
	Statement         string
	Query             string
	ParameterTypeOIDs []uint32
}

func DecodeParse(payload []byte) (Parse, error) {
	d := NewDecoder(payload)
	statement, err := d.CString()
	if err != nil {
		return Parse{}, err
	}
	query, err := d.CString()
	if err != nil {
		return Parse{}, err
	}
	n, err := d.Uint16()
	if err != nil {
		return Parse{}, err
	}
	if int(n) > d.Remaining()/4 {
		return Parse{}, fmt.Errorf("%w: invalid Parse parameter count", ErrMalformedPayload)
	}
	oids := make([]uint32, int(n))
	for i := range oids {
		oids[i], err = d.Uint32()
		if err != nil {
			return Parse{}, err
		}
	}
	if err := requireDone(d); err != nil {
		return Parse{}, err
	}
	return Parse{Statement: statement, Query: query, ParameterTypeOIDs: oids}, nil
}

type ReadyForQuery struct {
	TxStatus byte
}

func DecodeReadyForQuery(payload []byte) (ReadyForQuery, error) {
	if len(payload) != 1 {
		return ReadyForQuery{}, fmt.Errorf("%w: ReadyForQuery requires 1 byte", ErrMalformedPayload)
	}
	if payload[0] != 'I' && payload[0] != 'T' && payload[0] != 'E' {
		return ReadyForQuery{}, fmt.Errorf("%w: invalid transaction status %q", ErrMalformedPayload, payload[0])
	}
	return ReadyForQuery{TxStatus: payload[0]}, nil
}

type CommandComplete struct {
	Tag string
}

func DecodeCommandComplete(payload []byte) (CommandComplete, error) {
	d := NewDecoder(payload)
	tag, err := d.CString()
	if err != nil {
		return CommandComplete{}, err
	}
	if err := requireDone(d); err != nil {
		return CommandComplete{}, err
	}
	return CommandComplete{Tag: tag}, nil
}

type ParameterStatus struct {
	Name,
	Value string
}

func DecodeParameterStatus(payload []byte) (ParameterStatus, error) {
	d := NewDecoder(payload)
	name, err := d.CString()
	if err != nil {
		return ParameterStatus{}, err
	}
	value, err := d.CString()
	if err != nil {
		return ParameterStatus{}, err
	}
	if err := requireDone(d); err != nil {
		return ParameterStatus{}, err
	}
	return ParameterStatus{Name: name, Value: value}, nil
}

type BackendKeyData struct {
	ProcessID uint32
	SecretKey []byte
}

func DecodeBackendKeyData(payload []byte) (BackendKeyData, error) {
	d := NewDecoder(payload)
	pid, err := d.Uint32()
	if err != nil {
		return BackendKeyData{}, err
	}
	key, err := d.Bytes(d.Remaining())
	if err != nil {
		return BackendKeyData{}, err
	}
	if len(key) < 4 || len(key) > MaxCancelSecretKeyLength {
		return BackendKeyData{}, fmt.Errorf("%w: invalid backend secret-key length %d", ErrMalformedPayload, len(key))
	}
	return BackendKeyData{ProcessID: pid, SecretKey: key}, nil
}

type Authentication struct {
	Method uint32
	Data   []byte
}

func DecodeAuthentication(payload []byte) (Authentication, error) {
	d := NewDecoder(payload)
	method, err := d.Uint32()
	if err != nil {
		return Authentication{}, err
	}
	data, err := d.Bytes(d.Remaining())
	if err != nil {
		return Authentication{}, err
	}
	return Authentication{Method: method, Data: data}, nil
}

type ErrorField struct {
	Code  byte
	Value string
}

type ErrorResponse struct {
	Fields []ErrorField
}

func DecodeErrorResponse(payload []byte) (ErrorResponse, error) {
	d := NewDecoder(payload)
	result := ErrorResponse{}
	for d.Remaining() > 0 {
		code, err := d.Uint8()
		if err != nil {
			return ErrorResponse{}, err
		}
		if code == 0 {
			if !d.Done() {
				return ErrorResponse{}, fmt.Errorf("%w: bytes after ErrorResponse terminator", ErrMalformedPayload)
			}
			return result, nil
		}
		value, err := d.CString()
		if err != nil {
			return ErrorResponse{}, err
		}
		result.Fields = append(result.Fields, ErrorField{Code: code, Value: value})
	}
	return ErrorResponse{}, fmt.Errorf("%w: missing ErrorResponse terminator", ErrMalformedPayload)
}

type RowField struct {
	Name            string
	TableOID        uint32
	AttributeNumber int16
	TypeOID         uint32
	TypeSize        int16
	TypeModifier    int32
	FormatCode      int16
}

type RowDescription struct {
	Fields []RowField
}

func DecodeRowDescription(payload []byte) (RowDescription, error) {
	d := NewDecoder(payload)
	count, err := d.Uint16()
	if err != nil {
		return RowDescription{}, err
	}
	// Each field has at least a one-byte name terminator plus 18 fixed bytes.
	if int(count) > d.Remaining()/19 {
		return RowDescription{}, fmt.Errorf("%w: invalid RowDescription field count", ErrMalformedPayload)
	}
	fields := make([]RowField, int(count))
	for i := range fields {
		f := &fields[i]
		if f.Name, err = d.CString(); err != nil {
			return RowDescription{}, err
		}
		if f.TableOID, err = d.Uint32(); err != nil {
			return RowDescription{}, err
		}
		if f.AttributeNumber, err = d.Int16(); err != nil {
			return RowDescription{}, err
		}
		if f.TypeOID, err = d.Uint32(); err != nil {
			return RowDescription{}, err
		}
		if f.TypeSize, err = d.Int16(); err != nil {
			return RowDescription{}, err
		}
		if f.TypeModifier, err = d.Int32(); err != nil {
			return RowDescription{}, err
		}
		if f.FormatCode, err = d.Int16(); err != nil {
			return RowDescription{}, err
		}
	}
	if err := requireDone(d); err != nil {
		return RowDescription{}, err
	}
	return RowDescription{Fields: fields}, nil
}

type DataValue struct {
	Null  bool
	Bytes []byte
}
type DataRow struct {
	Values []DataValue
}

func DecodeDataRow(payload []byte) (DataRow, error) {
	d := NewDecoder(payload)
	count, err := d.Uint16()
	if err != nil {
		return DataRow{}, err
	}
	if int(count) > d.Remaining()/4 {
		return DataRow{}, fmt.Errorf("%w: invalid DataRow column count", ErrMalformedPayload)
	}
	values := make([]DataValue, int(count))
	for i := range values {
		n, err := d.Int32()
		if err != nil {
			return DataRow{}, err
		}
		if n == -1 {
			values[i].Null = true
			continue
		}
		if n < 0 {
			return DataRow{}, fmt.Errorf("%w: invalid DataRow value length %d", ErrMalformedPayload, n)
		}
		values[i].Bytes, err = d.Bytes(int(n))
		if err != nil {
			return DataRow{}, err
		}
	}
	if err := requireDone(d); err != nil {
		return DataRow{}, err
	}
	return DataRow{Values: values}, nil
}
