package partition

import (
	"bytes"
	"encoding/json"
	"math"
	"unicode/utf8"
)

var (
	leafPagePrefix   = []byte(`{"rows":[`)
	branchPagePrefix = []byte(`{"children":[`)
	rowKeyPrefix     = []byte(`{"key":`)
	rowValuePrefix   = []byte(`,"value":`)
	childHashPrefix  = []byte(`{"hash":`)
	childFirstPrefix = []byte(`,"first":`)
	childLastPrefix  = []byte(`,"last":`)
	childCountPrefix = []byte(`,"count":`)
)

// parseFastTreePage decodes canonical treePage JSON written by Tree.save without
// reflect overhead or per-row Value copies. On any non-canonical formatting,
// unexpected escape, or malformed syntax it returns false so the caller falls
// back to encoding/json.Unmarshal with identical semantics and error messages.
func parseFastTreePage(data []byte, root Root, out *treePage) bool {
	if !json.Valid(data) {
		return false
	}
	if bytes.HasPrefix(data, leafPagePrefix) {
		return parseFastLeafPage(data, root, out)
	}
	if bytes.HasPrefix(data, branchPagePrefix) {
		return parseFastBranchPage(data, out)
	}
	return false
}

func parseFastLeafPage(data []byte, root Root, out *treePage) bool {
	pos := len(leafPagePrefix)
	if pos >= len(data) || data[pos] == ']' {
		return false
	}
	capHint := min(int(root.Count), pageEntries)
	if capHint < 0 {
		capHint = 0
	}
	rows := make([]Row, 0, capHint)
	for {
		if !hasBytesAt(data, pos, rowKeyPrefix) {
			return false
		}
		pos += len(rowKeyPrefix)
		key, next, ok := parseFastJSONString(data, pos)
		if !ok {
			return false
		}
		pos = next
		if !hasBytesAt(data, pos, rowValuePrefix) {
			return false
		}
		pos += len(rowValuePrefix)
		valStart := pos
		valEnd, ok := skipFastJSONValue(data, pos)
		if !ok || valEnd <= valStart || valEnd >= len(data) || data[valEnd] != '}' {
			return false
		}
		pos = valEnd + 1
		if len(rows) >= pageEntries {
			return false
		}
		rows = append(rows, Row{Key: key, Value: data[valStart:valEnd:valEnd]})
		if pos >= len(data) {
			return false
		}
		if data[pos] == ',' {
			pos++
			continue
		}
		if data[pos] == ']' {
			pos++
			break
		}
		return false
	}
	if pos != len(data)-1 || data[pos] != '}' {
		return false
	}
	out.Rows = rows
	return true
}

func parseFastBranchPage(data []byte, out *treePage) bool {
	pos := len(branchPagePrefix)
	if pos >= len(data) || data[pos] == ']' {
		return false
	}
	capHint := bytes.Count(data[pos:], childHashPrefix)
	if capHint <= 0 || capHint > pageEntries {
		return false
	}
	children := make([]Root, 0, capHint)
	for {
		if !hasBytesAt(data, pos, childHashPrefix) {
			return false
		}
		pos += len(childHashPrefix)
		hash, next, ok := parseFastJSONString(data, pos)
		if !ok {
			return false
		}
		pos = next
		if !hasBytesAt(data, pos, childFirstPrefix) {
			return false
		}
		pos += len(childFirstPrefix)
		first, next, ok := parseFastJSONString(data, pos)
		if !ok {
			return false
		}
		pos = next
		if !hasBytesAt(data, pos, childLastPrefix) {
			return false
		}
		pos += len(childLastPrefix)
		last, next, ok := parseFastJSONString(data, pos)
		if !ok {
			return false
		}
		pos = next
		if !hasBytesAt(data, pos, childCountPrefix) {
			return false
		}
		pos += len(childCountPrefix)
		count, next, ok := parseFastPositiveInt64(data, pos)
		if !ok || next >= len(data) || data[next] != '}' {
			return false
		}
		pos = next + 1
		if len(children) >= pageEntries {
			return false
		}
		children = append(children, Root{Hash: hash, First: first, Last: last, Count: count})
		if pos >= len(data) {
			return false
		}
		if data[pos] == ',' {
			pos++
			continue
		}
		if data[pos] == ']' {
			pos++
			break
		}
		return false
	}
	if pos != len(data)-1 || data[pos] != '}' {
		return false
	}
	out.Children = children
	return true
}

func hasBytesAt(data []byte, pos int, want []byte) bool {
	return pos+len(want) <= len(data) && bytes.Equal(data[pos:pos+len(want)], want)
}

func parseFastJSONString(data []byte, pos int) (string, int, bool) {
	if pos >= len(data) || data[pos] != '"' {
		return "", 0, false
	}
	pos++
	start := pos
	hasEscape := false
	hasNonASCII := false
	for pos < len(data) {
		c := data[pos]
		if c == '"' {
			break
		}
		if c == '\\' {
			hasEscape = true
			pos += 2
			continue
		}
		if c >= 0x80 {
			hasNonASCII = true
		}
		pos++
	}
	if pos >= len(data) || data[pos] != '"' {
		return "", 0, false
	}
	raw := data[start:pos]
	if hasNonASCII && !utf8.Valid(raw) {
		return "", 0, false
	}
	if !hasEscape {
		return string(raw), pos + 1, true
	}
	var stack [256]byte
	var out []byte
	if len(raw) <= len(stack) {
		out = stack[:0]
	} else {
		out = make([]byte, 0, len(raw))
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] != '\\' {
			out = append(out, raw[i])
			continue
		}
		i++
		if i >= len(raw) {
			return "", 0, false
		}
		switch raw[i] {
		case '"', '\\', '/':
			out = append(out, raw[i])
		case 'b':
			out = append(out, '\b')
		case 'f':
			out = append(out, '\f')
		case 'n':
			out = append(out, '\n')
		case 'r':
			out = append(out, '\r')
		case 't':
			out = append(out, '\t')
		case 'u':
			if i+4 >= len(raw) {
				return "", 0, false
			}
			r, ok := parseHex4(raw[i+1 : i+5])
			if !ok || (r >= 0xD800 && r <= 0xDFFF) {
				return "", 0, false
			}
			out = utf8.AppendRune(out, r)
			i += 4
		default:
			return "", 0, false
		}
	}
	return string(out), pos + 1, true
}

func parseHex4(b []byte) (rune, bool) {
	var r rune
	for i := 0; i < 4; i++ {
		c := b[i]
		var v rune
		switch {
		case c >= '0' && c <= '9':
			v = rune(c - '0')
		case c >= 'a' && c <= 'f':
			v = rune(c-'a') + 10
		case c >= 'A' && c <= 'F':
			v = rune(c-'A') + 10
		default:
			return 0, false
		}
		r = (r << 4) | v
	}
	return r, true
}

func parseFastPositiveInt64(data []byte, pos int) (int64, int, bool) {
	if pos >= len(data) || data[pos] < '1' || data[pos] > '9' {
		return 0, 0, false
	}
	var n int64
	for pos < len(data) {
		c := data[pos]
		if c < '0' || c > '9' {
			break
		}
		d := int64(c - '0')
		if n > (math.MaxInt64-d)/10 {
			return 0, 0, false
		}
		n = n*10 + d
		pos++
	}
	return n, pos, true
}

func skipFastJSONValue(data []byte, pos int) (int, bool) {
	if pos >= len(data) {
		return 0, false
	}
	switch data[pos] {
	case '{', '[':
		depth := 1
		pos++
		for pos < len(data) && depth > 0 {
			switch data[pos] {
			case '"':
				pos++
				for pos < len(data) {
					c := data[pos]
					if c == '"' {
						pos++
						break
					}
					if c == '\\' {
						pos += 2
						continue
					}
					pos++
				}
			case '{', '[':
				depth++
				pos++
			case '}', ']':
				depth--
				pos++
			default:
				pos++
			}
		}
		return pos, depth == 0
	case '"':
		pos++
		for pos < len(data) {
			c := data[pos]
			if c == '"' {
				return pos + 1, true
			}
			if c == '\\' {
				pos += 2
				continue
			}
			pos++
		}
		return 0, false
	case ' ', '\t', '\r', '\n':
		return 0, false
	default:
		start := pos
		for pos < len(data) {
			c := data[pos]
			if c == ',' || c == '}' || c == ']' || c == ' ' || c == '\t' || c == '\r' || c == '\n' {
				break
			}
			pos++
		}
		return pos, pos > start
	}
}
