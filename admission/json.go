package admission

import (
	"bytes"
	"encoding/json"
	"io"
	"unicode/utf8"
)

// scalarEscapes checks what encoding/json deliberately accepts with replacement:
// invalid UTF-8 and lone UTF-16 surrogates. It is not a second JSON decoder.
func scalarEscapes(b []byte) bool {
	if !utf8.Valid(b) || bytes.HasPrefix(b, []byte{0xef, 0xbb, 0xbf}) {
		return false
	}
	inString := false
	for i := 0; i < len(b); i++ {
		if b[i] == '"' {
			inString = !inString
			continue
		}
		if !inString {
			continue
		}
		if b[i] < 0x20 {
			return false
		}
		if b[i] != '\\' {
			continue
		}
		i++
		if i >= len(b) {
			return false
		}
		if b[i] != 'u' {
			switch b[i] {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
				continue
			default:
				return false
			}
		}
		if i+4 >= len(b) {
			return false
		}
		v, ok := hex4(b[i+1 : i+5])
		if !ok {
			return false
		}
		i += 4
		if v >= 0xdc00 && v <= 0xdfff {
			return false
		}
		if v >= 0xd800 && v <= 0xdbff {
			if i+6 >= len(b) || b[i+1] != '\\' || b[i+2] != 'u' {
				return false
			}
			low, ok := hex4(b[i+3 : i+7])
			if !ok || low < 0xdc00 || low > 0xdfff {
				return false
			}
			i += 6
		}
	}
	return !inString
}
func hex4(b []byte) (uint16, bool) {
	var v uint16
	for _, c := range b {
		v <<= 4
		switch {
		case c >= '0' && c <= '9':
			v |= uint16(c - '0')
		case c >= 'a' && c <= 'f':
			v |= uint16(c - 'a' + 10)
		case c >= 'A' && c <= 'F':
			v |= uint16(c - 'A' + 10)
		default:
			return 0, false
		}
	}
	return v, true
}
func object(b []byte) (map[string]any, *Error) {
	if !scalarEscapes(b) {
		return nil, failure("SCHEMA")
	}
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	v, e := value(d, 0)
	if e != nil {
		return nil, e
	}
	if _, e := d.Token(); e != io.EOF {
		return nil, failure("SCHEMA")
	}
	m, ok := v.(map[string]any)
	if !ok {
		return nil, failure("SCHEMA")
	}
	return m, nil
}
func value(d *json.Decoder, depth int) (any, *Error) {
	if depth > 4 {
		return nil, failure("SCHEMA")
	}
	t, e := d.Token()
	if e != nil {
		return nil, failure("SCHEMA")
	}
	if delim, ok := t.(json.Delim); ok {
		switch delim {
		case '{':
			m := make(map[string]any)
			for d.More() {
				k, e := d.Token()
				if e != nil {
					return nil, failure("SCHEMA")
				}
				key, ok := k.(string)
				if !ok {
					return nil, failure("SCHEMA")
				}
				if _, exists := m[key]; exists {
					return nil, failure("SCHEMA")
				}
				v, childErr := value(d, depth+1)
				if childErr != nil {
					return nil, childErr
				}
				m[key] = v
			}
			end, e := d.Token()
			if e != nil || end != json.Delim('}') {
				return nil, failure("SCHEMA")
			}
			return m, nil
		case '[':
			a := make([]any, 0)
			for d.More() {
				v, e := value(d, depth+1)
				if e != nil {
					return nil, e
				}
				a = append(a, v)
			}
			end, e := d.Token()
			if e != nil || end != json.Delim(']') {
				return nil, failure("SCHEMA")
			}
			return a, nil
		default:
			return nil, failure("SCHEMA")
		}
	}
	return t, nil
}
