package storage

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
)

const (
	offsetPos    = 0
	timestampPos = 8
	keyLenPos    = 16
	valueLenPos  = 20
	crcPos       = 24
	headerSize   = 28
)

type LogEntry struct {
	Offset    uint64
	Timestamp uint64
	Key       []byte
	Value     []byte
}

func (e *LogEntry) Encode() ([]byte, error) {
	buf := new(bytes.Buffer)

	order := binary.BigEndian

	if err := binary.Write(buf, order, e.Offset); err != nil {
		return nil, err
	}
	if err := binary.Write(buf, order, e.Timestamp); err != nil {
		return nil, err
	}
	if err := binary.Write(buf, order, uint32(len(e.Key))); err != nil {
		return nil, err
	}
	if err := binary.Write(buf, order, uint32(len(e.Value))); err != nil {
		return nil, err
	}
	if err := binary.Write(buf, order, uint32(0)); err != nil {
		return nil, err
	}

	buf.Write(e.Key)
	buf.Write(e.Value)

	data := buf.Bytes()
	binary.BigEndian.PutUint32(data[crcPos:headerSize],
		checksum(data[:headerSize], data[headerSize:]))

	return data, nil
}

func DecodeLogEntry(data []byte) (*LogEntry, error) {
	reader := bytes.NewReader(data)
	e := new(LogEntry)
	order := binary.BigEndian

	// Read fixed-size fields
	if err := binary.Read(reader, order, &e.Offset); err != nil {
		return nil, err
	}
	if err := binary.Read(reader, order, &e.Timestamp); err != nil {
		return nil, err
	}

	var keyLen, valLen, crc uint32
	if err := binary.Read(reader, order, &keyLen); err != nil {
		return nil, err
	}
	if err := binary.Read(reader, order, &valLen); err != nil {
		return nil, err
	}
	if err := binary.Read(reader, order, &crc); err != nil {
		return nil, err
	}

	e.Key = make([]byte, keyLen)
	if _, err := io.ReadFull(reader, e.Key); err != nil {
		return nil, fmt.Errorf("failed to read key: %w", err)
	}

	e.Value = make([]byte, valLen)
	if _, err := io.ReadFull(reader, e.Value); err != nil {
		return nil, fmt.Errorf("failed to read value: %w", err)
	}

	if checksum(data[:headerSize], data[headerSize:headerSize+keyLen+valLen]) != crc {
		return nil, ErrCorruptRecord
	}

	return e, nil
}

func checksum(header, keyValue []byte) uint32 {
	c := crc32.ChecksumIEEE(header[:crcPos])
	return crc32.Update(c, crc32.IEEETable, keyValue)
}
