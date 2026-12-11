module codecs

import encoding.binary

// FlatBufBuilder constructs little-endian FlatBuffers binaries backwards from the tail,
// matching the FlatBuffers wire format required by Apache Arrow IPC metadata.
struct FlatBufBuilder {
mut:
	buf         []u8
	head        int
	vtable_locs []int
}

fn new_flatbuf_builder(initial_cap int) FlatBufBuilder {
	cap_size := if initial_cap < 256 { 256 } else { initial_cap }
	return FlatBufBuilder{
		buf:  []u8{len: cap_size}
		head: cap_size
	}
}

fn (mut fb FlatBufBuilder) ensure(needed int) {
	if fb.head >= needed {
		return
	}
	old_len := fb.buf.len
	used := old_len - fb.head
	mut new_len := old_len * 2
	for new_len - used < needed {
		new_len *= 2
	}
	mut next := []u8{len: new_len}
	new_head := new_len - used
	for i in 0 .. used {
		next[new_head + i] = fb.buf[fb.head + i]
	}
	fb.buf = next
	fb.head = new_head
}

@[inline]
fn (mut fb FlatBufBuilder) offset() int {
	return fb.buf.len - fb.head
}

fn (mut fb FlatBufBuilder) pad(n int) {
	fb.ensure(n)
	for _ in 0 .. n {
		fb.head--
		fb.buf[fb.head] = 0
	}
}

fn (mut fb FlatBufBuilder) prep(size int, additional_bytes int) {
	cur_offset := fb.offset() + additional_bytes
	align := (~cur_offset + 1) & (size - 1)
	if align > 0 {
		fb.pad(align)
	}
}

fn (mut fb FlatBufBuilder) put_u8(v u8) {
	fb.ensure(1)
	fb.head--
	fb.buf[fb.head] = v
}

fn (mut fb FlatBufBuilder) put_u16(v u16) {
	fb.prep(2, 0)
	fb.ensure(2)
	fb.head -= 2
	binary.little_endian_put_u16_at(mut fb.buf, v, fb.head)
}

fn (mut fb FlatBufBuilder) put_i16(v i16) {
	fb.put_u16(u16(v))
}

fn (mut fb FlatBufBuilder) put_u32(v u32) {
	fb.prep(4, 0)
	fb.ensure(4)
	fb.head -= 4
	binary.little_endian_put_u32_at(mut fb.buf, v, fb.head)
}

fn (mut fb FlatBufBuilder) put_i32(v i32) {
	fb.put_u32(u32(v))
}

fn (mut fb FlatBufBuilder) put_i64(v i64) {
	fb.prep(8, 0)
	fb.ensure(8)
	fb.head -= 8
	binary.little_endian_put_u64_at(mut fb.buf, u64(v), fb.head)
}

fn (mut fb FlatBufBuilder) put_uoffset(target_offset int) int {
	fb.prep(4, 0)
	rel := fb.offset() + 4 - target_offset
	fb.put_u32(u32(rel))
	return fb.offset()
}

fn (mut fb FlatBufBuilder) create_string(s string) int {
	fb.prep(4, 4 + s.len + 1)
	fb.put_u8(0)
	fb.ensure(s.len)
	fb.head -= s.len
	for i in 0 .. s.len {
		fb.buf[fb.head + i] = s[i]
	}
	fb.put_i32(i32(s.len))
	return fb.offset()
}

fn (mut fb FlatBufBuilder) create_uoffset_vector(offsets []int) int {
	fb.prep(4, 4 + offsets.len * 4)
	for i := offsets.len - 1; i >= 0; i-- {
		fb.put_uoffset(offsets[i])
	}
	fb.put_i32(i32(offsets.len))
	return fb.offset()
}

struct FbField {
	id        int
	offset    int // offset from start of table (object_end - slot_offset)
	is_offset bool
}

fn (mut fb FlatBufBuilder) write_table(num_fields int, write_fields fn (mut FlatBufBuilder) []FbField) int {
	table_start := fb.offset()
	fields := write_fields(mut fb)
	// Align object_start to 8 bytes so 64-bit and 32-bit fields stay naturally aligned.
	fb.prep(8, 4)
	fb.ensure(4)
	fb.head -= 4
	object_start := fb.offset()
	object_size := object_start - table_start

	vtable_len := 4 + num_fields * 2
	mut vtable := []u16{len: 2 + num_fields}
	vtable[0] = u16(vtable_len)
	vtable[1] = u16(object_size)
	for f in fields {
		if f.id >= 0 && f.id < num_fields {
			vtable[2 + f.id] = u16(object_start - f.offset)
		}
	}

	// Deduplicate identical vtable if already written.
	mut vtable_offset := 0
	for existing in fb.vtable_locs {
		pos := fb.buf.len - existing
		if pos + vtable_len > fb.buf.len {
			continue
		}
		existing_len := int(binary.little_endian_u16_at(fb.buf, pos))
		if existing_len != vtable_len {
			continue
		}
		mut same := true
		for i in 0 .. vtable.len {
			if binary.little_endian_u16_at(fb.buf, pos + i * 2) != vtable[i] {
				same = false
				break
			}
		}
		if same {
			vtable_offset = existing
			break
		}
	}

	if vtable_offset == 0 {
		fb.ensure(vtable_len)
		fb.head -= vtable_len
		for i, val in vtable {
			binary.little_endian_put_u16_at(mut fb.buf, val, fb.head + i * 2)
		}
		vtable_offset = fb.offset()
		fb.vtable_locs << vtable_offset
	}

	// Write positive offset from table_pos backwards to vtable_pos (vtable is earlier in buffer).
	soff := i32(vtable_offset - object_start)
	binary.little_endian_put_u32_at(mut fb.buf, u32(soff), fb.buf.len - object_start)
	return object_start
}

fn (mut fb FlatBufBuilder) finish(root_table_offset int) []u8 {
	fb.put_uoffset(root_table_offset)
	return fb.buf[fb.head..].clone()
}

// FlatBufReader decodes FlatBuffers tables and vectors with explicit bounds checking.
struct FlatBufReader {
	data []u8
}

fn (r FlatBufReader) root_offset() !int {
	if r.data.len < 8 {
		return error('flatbuf: buffer too short (${r.data.len} B)')
	}
	off := int(binary.little_endian_u32_at(r.data, 0))
	if off < 4 || off >= r.data.len {
		return error('flatbuf: invalid root offset ${off}')
	}
	return off
}

fn (r FlatBufReader) table_field_pos(table_pos int, field_id int) !int {
	if table_pos < 0 || table_pos + 4 > r.data.len {
		return error('flatbuf: table_pos ${table_pos} out of bounds')
	}
	vtable_rel := int(i32(binary.little_endian_u32_at(r.data, table_pos)))
	vtable_pos := table_pos - vtable_rel
	if vtable_pos < 0 || vtable_pos + 4 > r.data.len {
		return error('flatbuf: vtable_pos ${vtable_pos} out of bounds')
	}
	vtable_size := int(binary.little_endian_u16_at(r.data, vtable_pos))
	slot := 4 + field_id * 2
	if slot + 2 > vtable_size || vtable_pos + slot + 2 > r.data.len {
		return -1
	}
	field_off := int(binary.little_endian_u16_at(r.data, vtable_pos + slot))
	if field_off == 0 {
		return -1
	}
	abs_pos := table_pos + field_off
	if abs_pos < 0 || abs_pos >= r.data.len {
		return error('flatbuf: field offset out of bounds')
	}
	return abs_pos
}

fn (r FlatBufReader) read_u8(table_pos int, field_id int, default_val u8) !u8 {
	pos := r.table_field_pos(table_pos, field_id)!
	if pos < 0 {
		return default_val
	}
	return r.data[pos]
}

fn (r FlatBufReader) read_bool(table_pos int, field_id int, default_val bool) !bool {
	return r.read_u8(table_pos, field_id, if default_val { u8(1) } else { u8(0) })! != 0
}

fn (r FlatBufReader) read_i16(table_pos int, field_id int, default_val i16) !i16 {
	pos := r.table_field_pos(table_pos, field_id)!
	if pos < 0 {
		return default_val
	}
	if pos + 2 > r.data.len {
		return error('flatbuf: truncated i16')
	}
	return i16(binary.little_endian_u16_at(r.data, pos))
}

fn (r FlatBufReader) read_i32(table_pos int, field_id int, default_val i32) !i32 {
	pos := r.table_field_pos(table_pos, field_id)!
	if pos < 0 {
		return default_val
	}
	if pos + 4 > r.data.len {
		return error('flatbuf: truncated i32')
	}
	return i32(binary.little_endian_u32_at(r.data, pos))
}

fn (r FlatBufReader) read_i64(table_pos int, field_id int, default_val i64) !i64 {
	pos := r.table_field_pos(table_pos, field_id)!
	if pos < 0 {
		return default_val
	}
	if pos + 8 > r.data.len {
		return error('flatbuf: truncated i64')
	}
	return i64(binary.little_endian_u64_at(r.data, pos))
}

fn (r FlatBufReader) read_table(table_pos int, field_id int) !int {
	pos := r.table_field_pos(table_pos, field_id)!
	if pos < 0 {
		return -1
	}
	if pos + 4 > r.data.len {
		return error('flatbuf: truncated table offset')
	}
	rel := int(binary.little_endian_u32_at(r.data, pos))
	target := pos + rel
	if target < 0 || target >= r.data.len {
		return error('flatbuf: target table offset ${target} out of bounds')
	}
	return target
}

fn (r FlatBufReader) read_string(table_pos int, field_id int) !string {
	pos := r.table_field_pos(table_pos, field_id)!
	if pos < 0 {
		return ''
	}
	if pos + 4 > r.data.len {
		return error('flatbuf: truncated string offset')
	}
	rel := int(binary.little_endian_u32_at(r.data, pos))
	vec_pos := pos + rel
	if vec_pos < 0 || vec_pos + 4 > r.data.len {
		return error('flatbuf: string header out of bounds')
	}
	slen := int(i32(binary.little_endian_u32_at(r.data, vec_pos)))
	if slen < 0 || vec_pos + 4 + slen > r.data.len {
		return error('flatbuf: string length ${slen} out of bounds')
	}
	return r.data[vec_pos + 4..vec_pos + 4 + slen].bytestr()
}

fn (r FlatBufReader) read_vector_pos(table_pos int, field_id int) !(int, int) {
	pos := r.table_field_pos(table_pos, field_id)!
	if pos < 0 {
		return -1, 0
	}
	if pos + 4 > r.data.len {
		return error('flatbuf: truncated vector offset')
	}
	rel := int(binary.little_endian_u32_at(r.data, pos))
	vec_pos := pos + rel
	if vec_pos < 0 || vec_pos + 4 > r.data.len {
		return error('flatbuf: vector header out of bounds')
	}
	count := int(i32(binary.little_endian_u32_at(r.data, vec_pos)))
	if count < 0 {
		return error('flatbuf: negative vector length ${count}')
	}
	return vec_pos + 4, count
}

fn (r FlatBufReader) read_table_vector(table_pos int, field_id int) ![]int {
	start, count := r.read_vector_pos(table_pos, field_id)!
	if start < 0 || count == 0 {
		return []int{}
	}
	if start + count * 4 > r.data.len {
		return error('flatbuf: table vector exceeds buffer bounds')
	}
	mut out := []int{cap: count}
	for i in 0 .. count {
		elem_slot := start + i * 4
		rel := int(binary.little_endian_u32_at(r.data, elem_slot))
		target := elem_slot + rel
		if target < 0 || target >= r.data.len {
			return error('flatbuf: vector element offset out of bounds')
		}
		out << target
	}
	return out
}
