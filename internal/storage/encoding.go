package storage

import (
	"encoding/binary"
	"fmt"
	"strconv"
	"strings"
)

// encodeWALEntry encodes a WAL entry as: OP keylen:key [valuelen:value]
// Format: "PUT 5:hello 11:hello world" or "DEL 5:hello"
// This handles values with spaces, newlines, and special characters
func encodeWALEntry(op, key, value string) string {
	var sb strings.Builder
	sb.WriteString(op)
	sb.WriteString(" ")
	sb.WriteString(strconv.Itoa(len(key)))
	sb.WriteString(":")
	sb.WriteString(key)

	if op == "PUT" {
		sb.WriteString(" ")
		sb.WriteString(strconv.Itoa(len(value)))
		sb.WriteString(":")
		sb.WriteString(value)
	}

	return sb.String()
}

// decodeWALEntry decodes a WAL entry
func decodeWALEntry(line string) (op, key, value string, err error) {
	parts := strings.SplitN(line, " ", 3)
	if len(parts) < 2 {
		return "", "", "", fmt.Errorf("invalid WAL entry format")
	}

	op = parts[0]
	if op != "PUT" && op != "DEL" {
		return "", "", "", fmt.Errorf("invalid operation: %s", op)
	}

	// Parse key (format: length:data)
	keyPart := parts[1]
	keyColon := strings.Index(keyPart, ":")
	if keyColon == -1 {
		return "", "", "", fmt.Errorf("invalid key format: missing colon")
	}

	keyLen, err := strconv.Atoi(keyPart[:keyColon])
	if err != nil {
		return "", "", "", fmt.Errorf("invalid key length: %v", err)
	}

	keyData := keyPart[keyColon+1:]
	if len(keyData) != keyLen {
		return "", "", "", fmt.Errorf("key length mismatch: expected %d, got %d", keyLen, len(keyData))
	}
	key = keyData

	// Parse value (only for PUT)
	if op == "PUT" {
		if len(parts) < 3 {
			return "", "", "", fmt.Errorf("PUT operation missing value")
		}

		valuePart := parts[2]
		valueColon := strings.Index(valuePart, ":")
		if valueColon == -1 {
			return "", "", "", fmt.Errorf("invalid value format: missing colon")
		}

		valueLen, err := strconv.Atoi(valuePart[:valueColon])
		if err != nil {
			return "", "", "", fmt.Errorf("invalid value length: %v", err)
		}

		valueData := valuePart[valueColon+1:]
		if len(valueData) != valueLen {
			return "", "", "", fmt.Errorf("value length mismatch: expected %d, got %d", valueLen, len(valueData))
		}
		value = valueData
	}

	return op, key, value, nil
}

// encodeSSTableEntry encodes an SSTable entry as binary: [4 bytes keylen][key][4 bytes valuelen][value]
// Binary format is more efficient for SSTables
func encodeSSTableEntry(key, value string) []byte {
	keyBytes := []byte(key)
	valueBytes := []byte(value)

	buf := make([]byte, 4+len(keyBytes)+4+len(valueBytes))
	binary.BigEndian.PutUint32(buf[0:4], uint32(len(keyBytes)))
	copy(buf[4:], keyBytes)

	binary.BigEndian.PutUint32(buf[4+len(keyBytes):4+len(keyBytes)+4], uint32(len(valueBytes)))
	copy(buf[4+len(keyBytes)+4:], valueBytes)

	return buf
}

// decodeSSTableEntry decodes an SSTable entry from binary format
func decodeSSTableEntry(data []byte) (key, value string, bytesRead int, err error) {
	if len(data) < 4 {
		return "", "", 0, fmt.Errorf("invalid SSTable entry: too short for key length")
	}

	keyLen := int(binary.BigEndian.Uint32(data[0:4]))
	if len(data) < 4+keyLen {
		return "", "", 0, fmt.Errorf("invalid SSTable entry: incomplete key data")
	}

	key = string(data[4 : 4+keyLen])

	valueStart := 4 + keyLen
	if len(data) < valueStart+4 {
		return "", "", 0, fmt.Errorf("invalid SSTable entry: incomplete value length")
	}

	valueLen := int(binary.BigEndian.Uint32(data[valueStart : valueStart+4]))
	valueStart += 4

	if len(data) < valueStart+valueLen {
		return "", "", 0, fmt.Errorf("invalid SSTable entry: incomplete value data")
	}

	value = string(data[valueStart : valueStart+valueLen])
	bytesRead = valueStart + valueLen

	return key, value, bytesRead, nil
}
