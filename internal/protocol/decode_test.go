package protocol

import (
	"encoding/binary"
	"errors"
	"testing"
)

func TestDecodeQuery(t *testing.T) {
	got, err := DecodeQuery([]byte("SELECT 1\x00"))
	if err != nil {
		t.Fatal(err)
	}
	if got.SQL != "SELECT 1" {
		t.Fatalf("SQL = %q, want %q", got.SQL, "SELECT 1")
	}
}

func TestDecodeQueryRejectsMalformedPayload(t *testing.T) {
	tests := [][]byte{
		nil,
		[]byte("SELECT 1"),
		[]byte("SELECT 1\x00extra"),
	}

	for _, payload := range tests {
		_, err := DecodeQuery(payload)
		if !errors.Is(err, ErrMalformedPayload) {
			t.Errorf("payload %q: error = %v, want ErrMalformedPayload", payload, err)
		}
	}
}

func TestDecodeParameterStatus(t *testing.T) {
	payload := []byte("server_version\x0016.1\x00")

	got, err := DecodeParameterStatus(payload)
	if err != nil {
		t.Fatal(err)
	}
	if got.Name != "server_version" {
		t.Errorf("Name = %q, want server_version", got.Name)
	}
	if got.Value != "16.1" {
		t.Errorf("Value = %q, want 16.1", got.Value)
	}
}

func TestDecodeAuthentication(t *testing.T) {
	payload := make([]byte, 4)
	binary.BigEndian.PutUint32(payload, AuthOK)

	got, err := DecodeAuthentication(payload)
	if err != nil {
		t.Fatal(err)
	}
	if got.Method != AuthOK {
		t.Fatalf("Method = %d, want AuthOK", got.Method)
	}
	if len(got.Data) != 0 {
		t.Fatalf("Data = %v, want empty", got.Data)
	}
}

func TestDecodeCommandComplete(t *testing.T) {
	got, err := DecodeCommandComplete([]byte("SELECT 3\x00"))
	if err != nil {
		t.Fatal(err)
	}
	if got.Tag != "SELECT 3" {
		t.Fatalf("Tag = %q, want SELECT 3", got.Tag)
	}
}

func TestDecodeErrorResponse(t *testing.T) {
	payload := []byte{
		'S', 'E', 'R', 'R', 'O', 'R', 0,
		'C', '2', '2', '0', '0', '0', 0,
		0,
	}

	got, err := DecodeErrorResponse(payload)
	if err != nil {
		t.Fatal(err)
	}

	if len(got.Fields) != 2 {
		t.Fatalf("fields = %d, want 2", len(got.Fields))
	}
	if got.Fields[0].Code != 'S' || got.Fields[0].Value != "ERROR" {
		t.Errorf("unexpected severity field: %#v", got.Fields[0])
	}
	if got.Fields[1].Code != 'C' || got.Fields[1].Value != "22000" {
		t.Errorf("unexpected SQLSTATE field: %#v", got.Fields[1])
	}
}

func TestDecodeDataRow(t *testing.T) {
	// Two columns: "abc" and NULL.
	payload := make([]byte, 2+4+3+4)
	binary.BigEndian.PutUint16(payload[0:2], 2)
	binary.BigEndian.PutUint32(payload[2:6], 3)
	copy(payload[6:9], []byte("abc"))
	binary.BigEndian.PutUint32(payload[9:13], ^uint32(0))

	got, err := DecodeDataRow(payload)
	if err != nil {
		t.Fatal(err)
	}

	if len(got.Values) != 2 {
		t.Fatalf("values = %d, want 2", len(got.Values))
	}
	if got.Values[0].Null {
		t.Fatal("first value unexpectedly NULL")
	}
	if string(got.Values[0].Bytes) != "abc" {
		t.Errorf("first value = %q, want abc", got.Values[0].Bytes)
	}
	if !got.Values[1].Null {
		t.Fatal("second value should be NULL")
	}
}

func TestDecodeDataRowRejectsInvalidLength(t *testing.T) {
	// One column with an invalid negative length (-2).
	payload := []byte{
		0, 1,
		0xff, 0xff, 0xff, 0xfe,
	}

	_, err := DecodeDataRow(payload)
	if !errors.Is(err, ErrMalformedPayload) {
		t.Fatalf("error = %v, want ErrMalformedPayload", err)
	}
}
