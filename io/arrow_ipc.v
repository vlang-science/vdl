module io

import encoding.binary
import math
import os
import vdl.frame
import vdl.series

const arrow_ipc_magic = 'ARROW1'.bytes()
const arrow_continuation = u32(0xffffffff)
const arrow_metadata_v5 = i16(4)

// Arrow MessageHeader enum values (org.apache.arrow.flatbuf.MessageHeader).
const arrow_msg_schema = u8(1)
const arrow_msg_record_batch = u8(3)

// Arrow Type union values (org.apache.arrow.flatbuf.Type).
const arrow_type_int = u8(2)
const arrow_type_floating_point = u8(3)
const arrow_type_utf8 = u8(5)
const arrow_type_bool = u8(6)

struct ArrowBlock {
	offset           i64
	meta_data_length i32
	body_length      i64
}

struct ArrowBufferDesc {
	offset i64
	length i64
}

struct ArrowFieldNode {
	length     i64
	null_count i64
}

// to_arrow_stream encodes `df` in the Apache Arrow IPC Stream format
// (encapsulated FlatBuffers Schema + RecordBatch messages + EOS marker).
pub fn to_arrow_stream(df frame.DataFrame) ![]u8 {
	mut out := []u8{cap: 1024}
	schema_fb := encode_arrow_schema_message(df.schema())
	append_encapsulated_message(mut out, schema_fb, []u8{})

	body, nodes, buffers := encode_arrow_record_batch_body(df)!
	batch_fb := encode_arrow_record_batch_message(i64(df.height()), nodes, buffers, i64(body.len))
	append_encapsulated_message(mut out, batch_fb, body)

	// EOS marker: continuation + zero metadata length.
	append_u32_le(mut out, arrow_continuation)
	append_u32_le(mut out, 0)
	return out
}

// write_arrow_stream writes `df` as an Apache Arrow IPC stream file.
pub fn write_arrow_stream(df frame.DataFrame, path string) ! {
	bytes := to_arrow_stream(df)!
	os.write_file_array(path, bytes)!
}

// from_arrow_stream decodes an Apache Arrow IPC Stream into a `frame.DataFrame`.
pub fn from_arrow_stream(data []u8) !frame.DataFrame {
	mut pos := 0
	schema, next_pos := read_next_schema_message(data, pos)!
	pos = next_pos

	mut all_batches := []frame.DataFrame{}
	for pos + 8 <= data.len {
		cont := binary.little_endian_u32_at(data, pos)
		if cont == arrow_continuation {
			pos += 4
		}
		if pos + 4 > data.len {
			return error('io.from_arrow_stream: truncated message length')
		}
		meta_len := int(i32(binary.little_endian_u32_at(data, pos)))
		pos += 4
		if meta_len == 0 {
			break
		}
		if meta_len < 0 || pos + meta_len > data.len {
			return error('io.from_arrow_stream: invalid message metadata length ${meta_len}')
		}
		meta_bytes := data[pos..pos + meta_len]
		pos += meta_len

		msg_type, body_len, rb_pos := parse_arrow_message_header(meta_bytes)!
		if body_len < 0 || pos + int(body_len) > data.len {
			return error('io.from_arrow_stream: body_len (${body_len}) exceeds buffer')
		}
		body := data[pos..pos + int(body_len)]
		pos += int(body_len)
		if msg_type == arrow_msg_record_batch {
			all_batches << decode_arrow_record_batch(schema, meta_bytes, rb_pos, body)!
		}
	}

	if all_batches.len == 0 {
		return frame.empty(schema)
	}
	if all_batches.len == 1 {
		return all_batches[0]
	}
	return concat_dataframes(all_batches)
}

// read_arrow_stream reads an Apache Arrow IPC stream file from `path`.
pub fn read_arrow_stream(path string) !frame.DataFrame {
	data := os.read_bytes(path)!
	return from_arrow_stream(data)
}

// to_arrow_file encodes `df` in the Apache Arrow IPC File (Feather v2) format
// with leading/trailing `ARROW1` magic and FlatBuffers Footer.
pub fn to_arrow_file(df frame.DataFrame) ![]u8 {
	mut out := []u8{cap: 1024}
	out << arrow_ipc_magic
	out << u8(0)
	out << u8(0)

	schema := df.schema()
	schema_fb := encode_arrow_schema_message(schema)
	append_encapsulated_message(mut out, schema_fb, []u8{})

	batch_offset := i64(out.len)
	body, nodes, buffers := encode_arrow_record_batch_body(df)!
	batch_fb := encode_arrow_record_batch_message(i64(df.height()), nodes, buffers, i64(body.len))
	meta_start := out.len
	append_encapsulated_message(mut out, batch_fb, []u8{})
	meta_total_len := i32(out.len - meta_start)
	out << body

	// EOS marker before Footer.
	append_u32_le(mut out, arrow_continuation)
	append_u32_le(mut out, 0)

	blocks := [
		ArrowBlock{
			offset:           batch_offset
			meta_data_length: meta_total_len
			body_length:      i64(body.len)
		},
	]
	footer_fb := encode_arrow_footer(schema, blocks)
	out << footer_fb
	append_i32_le(mut out, i32(footer_fb.len))
	out << arrow_ipc_magic
	return out
}

// write_arrow_file writes `df` in Apache Arrow IPC File format to `path`.
pub fn write_arrow_file(df frame.DataFrame, path string) ! {
	bytes := to_arrow_file(df)!
	os.write_file_array(path, bytes)!
}

// from_arrow_file decodes an Apache Arrow IPC File (`ARROW1` magic + Footer + RecordBatches).
pub fn from_arrow_file(data []u8) !frame.DataFrame {
	if data.len < 24 {
		return error('io.from_arrow_file: file too short (${data.len} B)')
	}
	if data[..6] != arrow_ipc_magic {
		return error('io.from_arrow_file: missing leading ARROW1 magic')
	}
	if data[data.len - 6..] != arrow_ipc_magic {
		return error('io.from_arrow_file: missing trailing ARROW1 magic')
	}
	footer_len := int(i32(binary.little_endian_u32_at(data, data.len - 10)))
	footer_start := data.len - 10 - footer_len
	if footer_len <= 0 || footer_start < 8 {
		return error('io.from_arrow_file: invalid footer length ${footer_len}')
	}
	footer_bytes := data[footer_start..data.len - 10]
	schema, blocks := parse_arrow_footer(footer_bytes)!
	if blocks.len == 0 {
		return frame.empty(schema)
	}
	mut batches := []frame.DataFrame{cap: blocks.len}
	for blk in blocks {
		off := int(blk.offset)
		mlen := int(blk.meta_data_length)
		blen := int(blk.body_length)
		if off < 8 || mlen <= 8 || blen < 0 || off + mlen + blen > footer_start {
			return error('io.from_arrow_file: record batch block out of file bounds')
		}
		// Skip continuation + 4-byte metadata size at start of encapsulated message.
		mut msg_off := off
		if binary.little_endian_u32_at(data, msg_off) == arrow_continuation {
			msg_off += 4
		}
		actual_meta_len := int(i32(binary.little_endian_u32_at(data, msg_off)))
		msg_off += 4
		if actual_meta_len <= 0 || msg_off + actual_meta_len > off + mlen {
			return error('io.from_arrow_file: invalid encapsulated metadata length')
		}
		meta_bytes := data[msg_off..msg_off + actual_meta_len]
		msg_type, _, rb_pos := parse_arrow_message_header(meta_bytes)!
		if msg_type != arrow_msg_record_batch {
			return error('io.from_arrow_file: block does not point to a RecordBatch message')
		}
		body := data[off + mlen..off + mlen + blen]
		batches << decode_arrow_record_batch(schema, meta_bytes, rb_pos, body)!
	}
	if batches.len == 1 {
		return batches[0]
	}
	return concat_dataframes(batches)
}

// read_arrow_file reads an Apache Arrow IPC File from `path`.
pub fn read_arrow_file(path string) !frame.DataFrame {
	data := os.read_bytes(path)!
	return from_arrow_file(data)
}

fn append_u32_le(mut out []u8, v u32) {
	mut b := []u8{len: 4}
	binary.little_endian_put_u32(mut b, v)
	out << b
}

fn append_i32_le(mut out []u8, v i32) {
	append_u32_le(mut out, u32(v))
}

fn append_i64_le(mut out []u8, v i64) {
	mut b := []u8{len: 8}
	binary.little_endian_put_u64(mut b, u64(v))
	out << b
}

fn pad_to_8(mut out []u8) {
	rem := out.len & 7
	if rem != 0 {
		for _ in 0 .. 8 - rem {
			out << u8(0)
		}
	}
}

fn append_encapsulated_message(mut out []u8, flatbuf_meta []u8, body []u8) {
	padded_meta_len := (flatbuf_meta.len + 7) & ~7
	append_u32_le(mut out, arrow_continuation)
	append_i32_le(mut out, i32(padded_meta_len))
	out << flatbuf_meta
	for _ in 0 .. (padded_meta_len - flatbuf_meta.len) {
		out << u8(0)
	}
	if body.len > 0 {
		out << body
		pad_to_8(mut out)
	}
}

fn write_arrow_schema_table(mut fb FlatBufBuilder, schema frame.Schema) int {
	mut field_offsets := []int{cap: schema.fields.len}
	for f in schema.fields {
		name_off := fb.create_string(f.name)
		type_union, type_off := match f.dtype {
			.i64 {
				t_off := fb.write_table(2, fn (mut b FlatBufBuilder) []FbField {
					b.put_u8(1)
					f1 := b.offset()
					b.put_i32(64)
					f0 := b.offset()
					return [
						FbField{
							id:     0
							offset: f0
						},
						FbField{
							id:     1
							offset: f1
						},
					]
				})
				arrow_type_int, t_off
			}
			.f64 {
				t_off := fb.write_table(1, fn (mut b FlatBufBuilder) []FbField {
					b.put_i16(2) // Precision.DOUBLE
					f0 := b.offset()
					return [FbField{
						id:     0
						offset: f0
					}]
				})
				arrow_type_floating_point, t_off
			}
			.string {
				t_off := fb.write_table(0, fn (mut b FlatBufBuilder) []FbField {
					return []FbField{}
				})
				arrow_type_utf8, t_off
			}
			.bool {
				t_off := fb.write_table(0, fn (mut b FlatBufBuilder) []FbField {
					return []FbField{}
				})
				arrow_type_bool, t_off
			}
		}
		children_off := fb.create_uoffset_vector([]int{})
		nullable_u8 := if f.nullable { u8(1) } else { u8(0) }
		field_off := fb.write_table(6, fn [name_off, nullable_u8, type_union, type_off, children_off] (mut b FlatBufBuilder) []FbField {
			b.put_uoffset(children_off)
			f5 := b.offset()
			b.put_uoffset(type_off)
			f3 := b.offset()
			b.put_u8(type_union)
			f2 := b.offset()
			b.put_u8(nullable_u8)
			f1 := b.offset()
			b.put_uoffset(name_off)
			f0 := b.offset()
			return [
				FbField{
					id:     0
					offset: f0
				},
				FbField{
					id:     1
					offset: f1
				},
				FbField{
					id:     2
					offset: f2
				},
				FbField{
					id:     3
					offset: f3
				},
				FbField{
					id:     5
					offset: f5
				},
			]
		})
		field_offsets << field_off
	}
	fields_vec := fb.create_uoffset_vector(field_offsets)
	return fb.write_table(2, fn [fields_vec] (mut b FlatBufBuilder) []FbField {
		b.put_uoffset(fields_vec)
		f1 := b.offset()
		b.put_i16(0) // Endianness.Little
		f0 := b.offset()
		return [
			FbField{
				id:     0
				offset: f0
			},
			FbField{
				id:     1
				offset: f1
			},
		]
	})
}

fn encode_arrow_schema_message(schema frame.Schema) []u8 {
	mut fb := new_flatbuf_builder(512)
	schema_off := write_arrow_schema_table(mut fb, schema)
	msg_off := fb.write_table(4, fn [schema_off] (mut b FlatBufBuilder) []FbField {
		b.put_i64(0)
		f3 := b.offset()
		b.put_uoffset(schema_off)
		f2 := b.offset()
		b.put_u8(arrow_msg_schema)
		f1 := b.offset()
		b.put_i16(arrow_metadata_v5)
		f0 := b.offset()
		return [
			FbField{
				id:     0
				offset: f0
			},
			FbField{
				id:     1
				offset: f1
			},
			FbField{
				id:     2
				offset: f2
			},
			FbField{
				id:     3
				offset: f3
			},
		]
	})
	return fb.finish(msg_off)
}

fn encode_arrow_record_batch_body(df frame.DataFrame) !([]u8, []ArrowFieldNode, []ArrowBufferDesc) {
	mut body := []u8{cap: df.height() * df.width() * 8}
	mut nodes := []ArrowFieldNode{cap: df.width()}
	mut buffers := []ArrowBufferDesc{cap: df.width() * 3}
	nrows := df.height()

	for col in df.columns {
		nodes << ArrowFieldNode{
			length:     i64(nrows)
			null_count: i64(col.null_count())
		}
		// Buffer 0: validity bitmap (always emitted packed LSB-first, 8-byte aligned).
		val_bytes := col.validity.to_bytes()
		val_off := i64(body.len)
		body << val_bytes
		buffers << ArrowBufferDesc{
			offset: val_off
			length: i64(val_bytes.len)
		}
		pad_to_8(mut body)

		match col.dtype {
			.f64 {
				data_off := i64(body.len)
				mut raw := []u8{len: nrows * 8}
				for r in 0 .. nrows {
					bits := math.f64_bits(col.f64_data[r])
					binary.little_endian_put_u64_at(mut raw, bits, r * 8)
				}
				body << raw
				buffers << ArrowBufferDesc{
					offset: data_off
					length: i64(raw.len)
				}
				pad_to_8(mut body)
			}
			.i64 {
				data_off := i64(body.len)
				mut raw := []u8{len: nrows * 8}
				for r in 0 .. nrows {
					binary.little_endian_put_u64_at(mut raw, u64(col.i64_data[r]), r * 8)
				}
				body << raw
				buffers << ArrowBufferDesc{
					offset: data_off
					length: i64(raw.len)
				}
				pad_to_8(mut body)
			}
			.bool {
				data_off := i64(body.len)
				nbytes := (nrows + 7) / 8
				mut packed := []u8{len: nbytes}
				for r in 0 .. nrows {
					if col.bool_data[r] {
						packed[r >> 3] |= u8(1 << (r & 7))
					}
				}
				body << packed
				buffers << ArrowBufferDesc{
					offset: data_off
					length: i64(packed.len)
				}
				pad_to_8(mut body)
			}
			.string {
				off_buf_off := i64(body.len)
				mut offsets_raw := []u8{len: (nrows + 1) * 4}
				mut total_bytes := 0
				for r in 0 .. nrows {
					binary.little_endian_put_u32_at(mut offsets_raw, u32(i32(total_bytes)), r * 4)
					if col.is_valid(r) {
						total_bytes += col.str_data[r].len
					}
				}
				binary.little_endian_put_u32_at(mut offsets_raw, u32(i32(total_bytes)), nrows * 4)
				body << offsets_raw
				buffers << ArrowBufferDesc{
					offset: off_buf_off
					length: i64(offsets_raw.len)
				}
				pad_to_8(mut body)

				str_off := i64(body.len)
				for r in 0 .. nrows {
					if col.is_valid(r) && col.str_data[r].len > 0 {
						body << col.str_data[r].bytes()
					}
				}
				buffers << ArrowBufferDesc{
					offset: str_off
					length: i64(total_bytes)
				}
				pad_to_8(mut body)
			}
		}
	}
	return body, nodes, buffers
}

fn create_field_node_vector(mut fb FlatBufBuilder, nodes []ArrowFieldNode) int {
	fb.prep(8, 4 + nodes.len * 16)
	for i := nodes.len - 1; i >= 0; i-- {
		fb.put_i64(nodes[i].null_count)
		fb.put_i64(nodes[i].length)
	}
	fb.put_i32(i32(nodes.len))
	return fb.offset()
}

fn create_buffer_vector(mut fb FlatBufBuilder, buffers []ArrowBufferDesc) int {
	fb.prep(8, 4 + buffers.len * 16)
	for i := buffers.len - 1; i >= 0; i-- {
		fb.put_i64(buffers[i].length)
		fb.put_i64(buffers[i].offset)
	}
	fb.put_i32(i32(buffers.len))
	return fb.offset()
}

fn create_block_vector(mut fb FlatBufBuilder, blocks []ArrowBlock) int {
	fb.prep(8, 4 + blocks.len * 24)
	for i := blocks.len - 1; i >= 0; i-- {
		fb.put_i64(blocks[i].body_length)
		fb.pad(4)
		fb.put_i32(blocks[i].meta_data_length)
		fb.put_i64(blocks[i].offset)
	}
	fb.put_i32(i32(blocks.len))
	return fb.offset()
}

fn encode_arrow_record_batch_message(length i64, nodes []ArrowFieldNode, buffers []ArrowBufferDesc, body_len i64) []u8 {
	mut fb := new_flatbuf_builder(512)
	nodes_vec := create_field_node_vector(mut fb, nodes)
	bufs_vec := create_buffer_vector(mut fb, buffers)
	rb_off := fb.write_table(3, fn [length, nodes_vec, bufs_vec] (mut b FlatBufBuilder) []FbField {
		b.put_uoffset(bufs_vec)
		f2 := b.offset()
		b.put_uoffset(nodes_vec)
		f1 := b.offset()
		b.put_i64(length)
		f0 := b.offset()
		return [
			FbField{
				id:     0
				offset: f0
			},
			FbField{
				id:     1
				offset: f1
			},
			FbField{
				id:     2
				offset: f2
			},
		]
	})
	msg_off := fb.write_table(4, fn [rb_off, body_len] (mut b FlatBufBuilder) []FbField {
		b.put_i64(body_len)
		f3 := b.offset()
		b.put_uoffset(rb_off)
		f2 := b.offset()
		b.put_u8(arrow_msg_record_batch)
		f1 := b.offset()
		b.put_i16(arrow_metadata_v5)
		f0 := b.offset()
		return [
			FbField{
				id:     0
				offset: f0
			},
			FbField{
				id:     1
				offset: f1
			},
			FbField{
				id:     2
				offset: f2
			},
			FbField{
				id:     3
				offset: f3
			},
		]
	})
	return fb.finish(msg_off)
}

fn encode_arrow_footer(schema frame.Schema, blocks []ArrowBlock) []u8 {
	mut fb := new_flatbuf_builder(512)
	schema_off := write_arrow_schema_table(mut fb, schema)
	blocks_vec := create_block_vector(mut fb, blocks)
	footer_off := fb.write_table(4, fn [schema_off, blocks_vec] (mut b FlatBufBuilder) []FbField {
		b.put_uoffset(blocks_vec)
		f3 := b.offset()
		b.put_uoffset(schema_off)
		f1 := b.offset()
		b.put_i16(arrow_metadata_v5)
		f0 := b.offset()
		return [
			FbField{
				id:     0
				offset: f0
			},
			FbField{
				id:     1
				offset: f1
			},
			FbField{
				id:     3
				offset: f3
			},
		]
	})
	return fb.finish(footer_off)
}

fn read_next_schema_message(data []u8, start_pos int) !(frame.Schema, int) {
	mut pos := start_pos
	if pos + 8 > data.len {
		return error('io.arrow_ipc: truncated schema message header')
	}
	if binary.little_endian_u32_at(data, pos) == arrow_continuation {
		pos += 4
	}
	meta_len := int(i32(binary.little_endian_u32_at(data, pos)))
	pos += 4
	if meta_len <= 0 || pos + meta_len > data.len {
		return error('io.arrow_ipc: invalid schema metadata length ${meta_len}')
	}
	meta_bytes := data[pos..pos + meta_len]
	msg_type, body_len, schema_pos := parse_arrow_message_header(meta_bytes)!
	if msg_type != arrow_msg_schema || body_len != 0 {
		return error('io.arrow_ipc: expected Schema message (type=1), got type=${msg_type}')
	}
	schema := parse_arrow_schema_table(FlatBufReader{ data: meta_bytes }, schema_pos)!
	return schema, pos + meta_len
}

fn parse_arrow_message_header(meta_bytes []u8) !(u8, i64, int) {
	r := FlatBufReader{
		data: meta_bytes
	}
	msg_pos := r.root_offset()!
	msg_type := r.read_u8(msg_pos, 1, 0)!
	header_pos := r.read_table(msg_pos, 2)!
	if header_pos < 0 {
		return error('io.arrow_ipc: Message missing header table')
	}
	body_len := r.read_i64(msg_pos, 3, 0)!
	return msg_type, body_len, header_pos
}

fn parse_arrow_schema_table(r FlatBufReader, schema_pos int) !frame.Schema {
	field_positions := r.read_table_vector(schema_pos, 1)!
	if field_positions.len == 0 {
		return error('io.arrow_ipc: Schema contains zero fields')
	}
	mut fields := []frame.Field{cap: field_positions.len}
	for fpos in field_positions {
		name := r.read_string(fpos, 0)!
		nullable := r.read_bool(fpos, 1, true)!
		type_union := r.read_u8(fpos, 2, 0)!
		type_pos := r.read_table(fpos, 3)!
		dtype := match type_union {
			arrow_type_int {
				bit_w := r.read_i32(type_pos, 0, 64)!
				if bit_w != 64 {
					return error('io.arrow_ipc: only 64-bit Int is supported in vdl Arrow IPC, got bitWidth=${bit_w}')
				}
				series.DType.i64
			}
			arrow_type_floating_point {
				prec := r.read_i16(type_pos, 0, 2)!
				if prec != 2 {
					return error('io.arrow_ipc: only DOUBLE FloatingPoint is supported, got precision=${prec}')
				}
				series.DType.f64
			}
			arrow_type_utf8 {
				series.DType.string
			}
			arrow_type_bool {
				series.DType.bool
			}
			else {
				return error('io.arrow_ipc: unsupported Arrow Type id=${type_union}')
			}
		}
		fields << frame.Field{
			name:     name
			dtype:    dtype
			nullable: nullable
		}
	}
	return frame.Schema{
		fields: fields
	}
}

fn parse_arrow_footer(footer_bytes []u8) !(frame.Schema, []ArrowBlock) {
	r := FlatBufReader{
		data: footer_bytes
	}
	root := r.root_offset()!
	schema_pos := r.read_table(root, 1)!
	if schema_pos < 0 {
		return error('io.arrow_ipc: Footer missing Schema')
	}
	schema := parse_arrow_schema_table(r, schema_pos)!
	blk_start, blk_count := r.read_vector_pos(root, 3)!
	mut blocks := []ArrowBlock{cap: blk_count}
	if blk_start >= 0 && blk_count > 0 {
		if blk_start + blk_count * 24 > footer_bytes.len {
			return error('io.arrow_ipc: Footer recordBatches out of bounds')
		}
		for i in 0 .. blk_count {
			base := blk_start + i * 24
			blocks << ArrowBlock{
				offset:           i64(binary.little_endian_u64_at(footer_bytes, base))
				meta_data_length: i32(binary.little_endian_u32_at(footer_bytes, base + 8))
				body_length:      i64(binary.little_endian_u64_at(footer_bytes, base + 16))
			}
		}
	}
	return schema, blocks
}

fn decode_arrow_record_batch(schema frame.Schema, meta_bytes []u8, rb_pos int, body []u8) !frame.DataFrame {
	r := FlatBufReader{
		data: meta_bytes
	}
	nrows := int(r.read_i64(rb_pos, 0, 0)!)
	if nrows < 0 {
		return error('io.arrow_ipc: negative RecordBatch row length ${nrows}')
	}
	nodes_start, nodes_count := r.read_vector_pos(rb_pos, 1)!
	if nodes_count != schema.fields.len {
		return error('io.arrow_ipc: RecordBatch nodes (${nodes_count}) != schema fields (${schema.fields.len})')
	}
	if nodes_start < 0 || nodes_start + nodes_count * 16 > meta_bytes.len {
		return error('io.arrow_ipc: RecordBatch nodes out of bounds')
	}
	bufs_start, bufs_count := r.read_vector_pos(rb_pos, 2)!
	if bufs_start < 0 || bufs_start + bufs_count * 16 > meta_bytes.len {
		return error('io.arrow_ipc: RecordBatch buffers out of bounds')
	}
	mut buffers := []ArrowBufferDesc{cap: bufs_count}
	for i in 0 .. bufs_count {
		base := bufs_start + i * 16
		buffers << ArrowBufferDesc{
			offset: i64(binary.little_endian_u64_at(meta_bytes, base))
			length: i64(binary.little_endian_u64_at(meta_bytes, base + 8))
		}
	}

	mut buf_idx := 0
	mut cols := []series.Series{cap: schema.fields.len}
	for fi, field in schema.fields {
		node_base := nodes_start + fi * 16
		node_len := int(i64(binary.little_endian_u64_at(meta_bytes, node_base)))
		node_nulls := int(i64(binary.little_endian_u64_at(meta_bytes, node_base + 8)))
		if node_len != nrows {
			return error('io.arrow_ipc: field `${field.name}` node length ${node_len} != batch length ${nrows}')
		}
		if buf_idx >= buffers.len {
			return error('io.arrow_ipc: missing validity buffer for `${field.name}`')
		}
		val_desc := buffers[buf_idx]
		buf_idx++
		validity := if val_desc.length == 0 && node_nulls == 0 {
			series.ValidityBitmap.all_valid(nrows)!
		} else {
			slice := slice_body(body, val_desc)!
			series.ValidityBitmap.from_bytes(slice, nrows)!
		}

		match field.dtype {
			.f64 {
				if buf_idx >= buffers.len {
					return error('io.arrow_ipc: missing f64 values buffer for `${field.name}`')
				}
				d_desc := buffers[buf_idx]
				buf_idx++
				raw := slice_body(body, d_desc)!
				if raw.len < nrows * 8 {
					return error('io.arrow_ipc: truncated f64 buffer for `${field.name}`')
				}
				mut vals := []f64{len: nrows}
				for i in 0 .. nrows {
					bits := binary.little_endian_u64_at(raw, i * 8)
					vals[i] = math.f64_from_bits(bits)
				}
				cols << series.new_from_parts(field.name, .f64, validity, vals, []i64{},
					[]string{}, []bool{})!
			}
			.i64 {
				if buf_idx >= buffers.len {
					return error('io.arrow_ipc: missing i64 values buffer for `${field.name}`')
				}
				d_desc := buffers[buf_idx]
				buf_idx++
				raw := slice_body(body, d_desc)!
				if raw.len < nrows * 8 {
					return error('io.arrow_ipc: truncated i64 buffer for `${field.name}`')
				}
				mut vals := []i64{len: nrows}
				for i in 0 .. nrows {
					vals[i] = i64(binary.little_endian_u64_at(raw, i * 8))
				}
				cols << series.new_from_parts(field.name, .i64, validity, []f64{}, vals,
					[]string{}, []bool{})!
			}
			.bool {
				if buf_idx >= buffers.len {
					return error('io.arrow_ipc: missing bool values buffer for `${field.name}`')
				}
				d_desc := buffers[buf_idx]
				buf_idx++
				raw := slice_body(body, d_desc)!
				needed := (nrows + 7) / 8
				if raw.len < needed {
					return error('io.arrow_ipc: truncated bool buffer for `${field.name}`')
				}
				mut vals := []bool{len: nrows}
				for i in 0 .. nrows {
					vals[i] = ((raw[i >> 3] >> (i & 7)) & 1) == 1
				}
				cols << series.new_from_parts(field.name, .bool, validity, []f64{}, []i64{},
					[]string{}, vals)!
			}
			.string {
				if buf_idx + 1 >= buffers.len {
					return error('io.arrow_ipc: missing utf8 buffers for `${field.name}`')
				}
				off_desc := buffers[buf_idx]
				str_desc := buffers[buf_idx + 1]
				buf_idx += 2
				off_raw := slice_body(body, off_desc)!
				if off_raw.len < (nrows + 1) * 4 {
					return error('io.arrow_ipc: truncated utf8 offsets buffer for `${field.name}`')
				}
				str_raw := slice_body(body, str_desc)!
				mut vals := []string{len: nrows}
				for i in 0 .. nrows {
					s0 := int(i32(binary.little_endian_u32_at(off_raw, i * 4)))
					s1 := int(i32(binary.little_endian_u32_at(off_raw, (i + 1) * 4)))
					if s0 < 0 || s1 < s0 || s1 > str_raw.len {
						return error('io.arrow_ipc: invalid utf8 offset [${s0}, ${s1}) for `${field.name}`')
					}
					if validity.is_valid(i) {
						vals[i] = str_raw[s0..s1].bytestr()
					}
				}
				cols << series.new_from_parts(field.name, .string, validity, []f64{}, []i64{},
					vals, []bool{})!
			}
		}
	}
	return frame.new(cols)
}

fn slice_body(body []u8, desc ArrowBufferDesc) ![]u8 {
	if desc.offset < 0 || desc.length < 0 || desc.offset + desc.length > i64(body.len) {
		return error('io.arrow_ipc: buffer [${desc.offset}, ${desc.offset + desc.length}) exceeds body len ${body.len}')
	}
	return body[int(desc.offset)..int(desc.offset + desc.length)]
}

fn concat_dataframes(dfs []frame.DataFrame) !frame.DataFrame {
	if dfs.len == 0 {
		return error('io.concat_dataframes: empty input')
	}
	if dfs.len == 1 {
		return dfs[0]
	}
	base_schema := dfs[0].schema()
	mut total_rows := 0
	for df in dfs {
		total_rows += df.height()
	}
	mut cols := []series.Series{cap: base_schema.fields.len}
	for ci, field in base_schema.fields {
		mut valid := []bool{cap: total_rows}
		for df in dfs {
			c := df.columns[ci]
			for r in 0 .. df.height() {
				valid << c.is_valid(r)
			}
		}
		vbitmap := series.ValidityBitmap.from_bools(valid)
		match field.dtype {
			.f64 {
				mut vals := []f64{cap: total_rows}
				for df in dfs {
					vals << df.columns[ci].f64_data
				}
				cols << series.new_from_parts(field.name, .f64, vbitmap, vals, []i64{},
					[]string{}, []bool{})!
			}
			.i64 {
				mut vals := []i64{cap: total_rows}
				for df in dfs {
					vals << df.columns[ci].i64_data
				}
				cols << series.new_from_parts(field.name, .i64, vbitmap, []f64{}, vals,
					[]string{}, []bool{})!
			}
			.string {
				mut vals := []string{cap: total_rows}
				for df in dfs {
					vals << df.columns[ci].str_data
				}
				cols << series.new_from_parts(field.name, .string, vbitmap, []f64{}, []i64{},
					vals, []bool{})!
			}
			.bool {
				mut vals := []bool{cap: total_rows}
				for df in dfs {
					vals << df.columns[ci].bool_data
				}
				cols << series.new_from_parts(field.name, .bool, vbitmap, []f64{}, []i64{},
					[]string{}, vals)!
			}
		}
	}
	return frame.new(cols)
}
