module codecs

import encoding.binary

// Thrift TCompactProtocol type tags.
const tc_stop = u8(0)
const tc_bool_true = u8(1)
const tc_bool_false = u8(2)
const tc_i8 = u8(3)
const tc_i16 = u8(4)
const tc_i32 = u8(5)
const tc_i64 = u8(6)
const tc_double = u8(7)
const tc_binary = u8(8)
const tc_list = u8(9)
const tc_set = u8(10)
const tc_map = u8(11)
const tc_struct = u8(12)

// ThriftCompactWriter encodes Thrift structs using Apache Thrift TCompactProtocol.
struct ThriftCompactWriter {
mut:
	buf      []u8
	last_ids []i16
	last_id  i16
}

fn new_thrift_writer(cap_hint int) ThriftCompactWriter {
	return ThriftCompactWriter{
		buf:      []u8{cap: cap_hint}
		last_ids: []i16{cap: 8}
		last_id:  0
	}
}

fn (mut w ThriftCompactWriter) write_struct_begin() {
	w.last_ids << w.last_id
	w.last_id = 0
}

fn (mut w ThriftCompactWriter) write_struct_end() {
	w.buf << tc_stop
	if w.last_ids.len > 0 {
		w.last_id = w.last_ids.pop()
	} else {
		w.last_id = 0
	}
}

fn (mut w ThriftCompactWriter) write_field_begin(field_id i16, ctype u8) {
	delta := field_id - w.last_id
	if delta > 0 && delta <= 15 {
		w.buf << u8((u8(delta) << 4) | (ctype & 0x0f))
	} else {
		w.buf << (ctype & 0x0f)
		w.write_zigzag_i32(i32(field_id))
	}
	w.last_id = field_id
}

fn (mut w ThriftCompactWriter) write_i32_field(field_id i16, val i32) {
	w.write_field_begin(field_id, tc_i32)
	w.write_zigzag_i32(val)
}

fn (mut w ThriftCompactWriter) write_i64_field(field_id i16, val i64) {
	w.write_field_begin(field_id, tc_i64)
	w.write_zigzag_i64(val)
}

fn (mut w ThriftCompactWriter) write_string_field(field_id i16, val string) {
	w.write_field_begin(field_id, tc_binary)
	w.write_uvarint(u64(val.len))
	if val.len > 0 {
		w.buf << val.bytes()
	}
}

fn (mut w ThriftCompactWriter) write_list_begin(elem_type u8, count int) {
	if count < 15 {
		w.buf << u8((u8(count) << 4) | (elem_type & 0x0f))
	} else {
		w.buf << u8(0xf0 | (elem_type & 0x0f))
		w.write_uvarint(u64(count))
	}
}

fn (mut w ThriftCompactWriter) write_zigzag_i32(n i32) {
	u := u32((n << 1) ^ (n >> 31))
	w.write_uvarint(u64(u))
}

fn (mut w ThriftCompactWriter) write_zigzag_i64(n i64) {
	u := u64((n << 1) ^ (n >> 63))
	w.write_uvarint(u)
}

fn (mut w ThriftCompactWriter) write_uvarint(val u64) {
	mut v := val
	for v >= 0x80 {
		w.buf << u8((v & 0x7f) | 0x80)
		v >>= 7
	}
	w.buf << u8(v)
}

// ThriftCompactReader decodes Apache Thrift TCompactProtocol payloads safely.
struct ThriftCompactReader {
	data []u8
mut:
	pos      int
	last_ids []i16
	last_id  i16
}

fn new_thrift_reader(data []u8) ThriftCompactReader {
	return ThriftCompactReader{
		data:     data
		pos:      0
		last_ids: []i16{cap: 8}
		last_id:  0
	}
}

fn (mut r ThriftCompactReader) read_u8() !u8 {
	if r.pos >= r.data.len {
		return error('thrift: unexpected EOF at pos ${r.pos}')
	}
	b := r.data[r.pos]
	r.pos++
	return b
}

fn (mut r ThriftCompactReader) read_uvarint() !u64 {
	mut res := u64(0)
	mut shift := u32(0)
	for {
		b := r.read_u8()!
		if shift >= 64 {
			return error('thrift: varint overflow')
		}
		res |= u64(b & 0x7f) << shift
		if (b & 0x80) == 0 {
			return res
		}
		shift += 7
	}
	return res
}

fn (mut r ThriftCompactReader) read_zigzag_i32() !i32 {
	u := u32(r.read_uvarint()!)
	return i32(u >> 1) ^ -i32(u & 1)
}

fn (mut r ThriftCompactReader) read_zigzag_i64() !i64 {
	u := r.read_uvarint()!
	return i64(u >> 1) ^ -i64(u & 1)
}

fn (mut r ThriftCompactReader) read_string() !string {
	n := int(r.read_uvarint()!)
	if n < 0 || r.pos + n > r.data.len {
		return error('thrift: binary length ${n} out of bounds at pos ${r.pos}')
	}
	s := r.data[r.pos..r.pos + n].bytestr()
	r.pos += n
	return s
}

fn (mut r ThriftCompactReader) read_struct_begin() {
	r.last_ids << r.last_id
	r.last_id = 0
}

fn (mut r ThriftCompactReader) read_struct_end() {
	if r.last_ids.len > 0 {
		r.last_id = r.last_ids.pop()
	} else {
		r.last_id = 0
	}
}

// read_field_begin returns `(field_id, compact_type)`. Returns `(0, tc_stop)` at struct end.
fn (mut r ThriftCompactReader) read_field_begin() !(i16, u8) {
	b := r.read_u8()!
	if b == tc_stop {
		return 0, tc_stop
	}
	modifier := i16((b >> 4) & 0x0f)
	ctype := b & 0x0f
	field_id := if modifier == 0 {
		i16(r.read_zigzag_i32()!)
	} else {
		r.last_id + modifier
	}
	r.last_id = field_id
	return field_id, ctype
}

fn (mut r ThriftCompactReader) read_list_begin() !(u8, int) {
	size_and_type := r.read_u8()!
	elem_type := size_and_type & 0x0f
	mut count := int((size_and_type >> 4) & 0x0f)
	if count == 15 {
		count = int(r.read_uvarint()!)
	}
	if count < 0 {
		return error('thrift: negative list count ${count}')
	}
	return elem_type, count
}

fn (mut r ThriftCompactReader) skip(ctype u8) ! {
	match ctype {
		tc_bool_true, tc_bool_false {
			return
		}
		tc_i8 {
			_ = r.read_u8()!
		}
		tc_i16, tc_i32 {
			_ = r.read_uvarint()!
		}
		tc_i64 {
			_ = r.read_uvarint()!
		}
		tc_double {
			if r.pos + 8 > r.data.len {
				return error('thrift: truncated double')
			}
			_ = binary.little_endian_u64_at(r.data, r.pos)
			r.pos += 8
		}
		tc_binary {
			n := int(r.read_uvarint()!)
			if n < 0 || r.pos + n > r.data.len {
				return error('thrift: truncated binary skip')
			}
			r.pos += n
		}
		tc_list, tc_set {
			et, cnt := r.read_list_begin()!
			for _ in 0 .. cnt {
				r.skip(et)!
			}
		}
		tc_map {
			cnt := int(r.read_uvarint()!)
			if cnt == 0 {
				return
			}
			kv_types := r.read_u8()!
			kt := (kv_types >> 4) & 0x0f
			vt := kv_types & 0x0f
			for _ in 0 .. cnt {
				r.skip(kt)!
				r.skip(vt)!
			}
		}
		tc_struct {
			r.read_struct_begin()
			for {
				_, ft := r.read_field_begin()!
				if ft == tc_stop {
					break
				}
				r.skip(ft)!
			}
			r.read_struct_end()
		}
		else {
			return error('thrift: unsupported compact type ${ctype}')
		}
	}
}
