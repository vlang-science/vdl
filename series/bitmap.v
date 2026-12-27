module series

// ValidityBitmap stores per-row validity bits in Arrow/Parquet LSB-first order
// (bit 1 = valid, bit 0 = null). An empty `bytes` slice with `len > 0` and
// `all_valid_fast == true` represents a column with zero nulls without allocating.
pub struct ValidityBitmap {
pub:
	len int
mut:
	bytes          []u8
	all_valid_fast bool
	cached_nulls   int
}

// all_valid creates a ValidityBitmap of length `n` where every row is valid.
pub fn ValidityBitmap.all_valid(n int) !ValidityBitmap {
	if n < 0 {
		return error('series.ValidityBitmap.all_valid: length must be non-negative, got ${n}')
	}
	return ValidityBitmap{
		len:            n
		bytes:          []u8{}
		all_valid_fast: true
		cached_nulls:   0
	}
}

// from_bools builds a ValidityBitmap from a boolean mask (`true` = valid, `false` = null).
pub fn ValidityBitmap.from_bools(valid []bool) ValidityBitmap {
	n := valid.len
	if n == 0 {
		return ValidityBitmap{
			len:            0
			bytes:          []u8{}
			all_valid_fast: true
			cached_nulls:   0
		}
	}
	mut nulls := 0
	for v in valid {
		if !v {
			nulls++
		}
	}
	if nulls == 0 {
		return ValidityBitmap{
			len:            n
			bytes:          []u8{}
			all_valid_fast: true
			cached_nulls:   0
		}
	}
	num_bytes := (n + 7) / 8
	mut bytes := []u8{len: num_bytes}
	for i, v in valid {
		if v {
			bytes[i >> 3] |= u8(1 << (i & 7))
		}
	}
	return ValidityBitmap{
		len:            n
		bytes:          bytes
		all_valid_fast: false
		cached_nulls:   nulls
	}
}

// from_bytes wraps packed LSB-first validity bytes for `n` elements.
pub fn ValidityBitmap.from_bytes(bytes []u8, n int) !ValidityBitmap {
	if n < 0 {
		return error('series.ValidityBitmap.from_bytes: length must be non-negative, got ${n}')
	}
	needed := (n + 7) / 8
	if bytes.len < needed {
		return error('series.ValidityBitmap.from_bytes: expected at least ${needed} bytes for len=${n}, got ${bytes.len}')
	}
	mut cloned := bytes[..needed].clone()
	// Mask off unused trailing bits in the final byte so null counts stay exact.
	if n > 0 && (n & 7) != 0 {
		mask := u8((1 << (n & 7)) - 1)
		cloned[needed - 1] &= mask
	}
	mut nulls := 0
	for i in 0 .. n {
		if ((cloned[i >> 3] >> (i & 7)) & 1) == 0 {
			nulls++
		}
	}
	if nulls == 0 {
		return ValidityBitmap{
			len:            n
			bytes:          []u8{}
			all_valid_fast: true
			cached_nulls:   0
		}
	}
	return ValidityBitmap{
		len:            n
		bytes:          cloned
		all_valid_fast: false
		cached_nulls:   nulls
	}
}

// ValidityBitmap.from_packed_owned constructs a ValidityBitmap from already-packed LSB-first
// `bytes` and a precomputed `null_count` without cloning or rescanning.
pub fn ValidityBitmap.from_packed_owned(bytes []u8, n int, null_count int) !ValidityBitmap {
	if n < 0 {
		return error('series.ValidityBitmap.from_packed_owned: length must be non-negative, got ${n}')
	}
	if null_count < 0 || null_count > n {
		return error('series.ValidityBitmap.from_packed_owned: invalid null_count ${null_count} for len=${n}')
	}
	if null_count == 0 {
		return ValidityBitmap{
			len:            n
			bytes:          []u8{}
			all_valid_fast: true
			cached_nulls:   0
		}
	}
	needed := (n + 7) / 8
	if bytes.len < needed {
		return error('series.ValidityBitmap.from_packed_owned: expected at least ${needed} bytes for len=${n}, got ${bytes.len}')
	}
	return ValidityBitmap{
		len:            n
		bytes:          if bytes.len == needed { bytes } else { bytes[..needed] }
		all_valid_fast: false
		cached_nulls:   null_count
	}
}

// is_valid returns true if row `idx` is non-null. Out-of-bounds returns false.
@[inline]
pub fn (b ValidityBitmap) is_valid(idx int) bool {
	if idx < 0 || idx >= b.len {
		return false
	}
	if b.all_valid_fast {
		return true
	}
	return ((b.bytes[idx >> 3] >> (idx & 7)) & 1) == 1
}

// is_null returns true if row `idx` is null (or out-of-bounds).
@[inline]
pub fn (b ValidityBitmap) is_null(idx int) bool {
	return !b.is_valid(idx)
}

// has_nulls returns true if at least one row is null.
@[inline]
pub fn (b ValidityBitmap) has_nulls() bool {
	return b.cached_nulls > 0
}

// null_count returns the number of null entries in the bitmap.
@[inline]
pub fn (b ValidityBitmap) null_count() int {
	return b.cached_nulls
}

// set_valid sets row `idx` validity bit to `valid`.
pub fn (mut b ValidityBitmap) set_valid(idx int, valid bool) ! {
	if idx < 0 || idx >= b.len {
		return error('series.ValidityBitmap.set_valid: index ${idx} out of range [0, ${b.len})')
	}
	if b.all_valid_fast {
		if valid {
			return
		}
		b.materialize()
	}
	was_valid := ((b.bytes[idx >> 3] >> (idx & 7)) & 1) == 1
	if was_valid == valid {
		return
	}
	if valid {
		b.bytes[idx >> 3] |= u8(1 << (idx & 7))
		b.cached_nulls--
	} else {
		b.bytes[idx >> 3] &= ~u8(1 << (idx & 7))
		b.cached_nulls++
	}
}

fn (mut b ValidityBitmap) materialize() {
	if !b.all_valid_fast {
		return
	}
	needed := (b.len + 7) / 8
	b.bytes = []u8{len: needed, init: u8(0xff)}
	if b.len > 0 && (b.len & 7) != 0 {
		b.bytes[needed - 1] = u8((1 << (b.len & 7)) - 1)
	}
	b.all_valid_fast = false
}

// to_bytes returns a packed LSB-first byte slice representing all `len` bits.
pub fn (b ValidityBitmap) to_bytes() []u8 {
	if b.len == 0 {
		return []u8{}
	}
	if b.all_valid_fast {
		needed := (b.len + 7) / 8
		mut out := []u8{len: needed, init: u8(0xff)}
		if (b.len & 7) != 0 {
			out[needed - 1] = u8((1 << (b.len & 7)) - 1)
		}
		return out
	}
	return b.bytes.clone()
}

// clone returns an independent copy of the ValidityBitmap.
pub fn (b ValidityBitmap) clone() ValidityBitmap {
	return ValidityBitmap{
		len:            b.len
		bytes:          b.bytes.clone()
		all_valid_fast: b.all_valid_fast
		cached_nulls:   b.cached_nulls
	}
}

// slice returns a ValidityBitmap covering `[start .. start + count)`.
pub fn (b ValidityBitmap) slice(start int, count int) !ValidityBitmap {
	if start < 0 || count < 0 || start + count > b.len {
		return error('series.ValidityBitmap.slice: invalid range [${start}, ${start + count}) for len=${b.len}')
	}
	if b.all_valid_fast {
		return ValidityBitmap.all_valid(count)!
	}
	mut valid := []bool{cap: count}
	for i in start .. start + count {
		valid << b.is_valid(i)
	}
	return ValidityBitmap.from_bools(valid)
}

// take gathers validity bits at `indices`. Negative indices (`< 0`) produce null bits.
pub fn (b ValidityBitmap) take(indices []int) !ValidityBitmap {
	if b.all_valid_fast {
		mut all_non_neg := true
		for idx in indices {
			if idx < 0 {
				all_non_neg = false
			} else if idx >= b.len {
				return error('series.ValidityBitmap.take: index ${idx} out of range [0, ${b.len})')
			}
		}
		if all_non_neg {
			return ValidityBitmap.all_valid(indices.len)!
		}
	}
	mut valid := []bool{cap: indices.len}
	for idx in indices {
		if idx < 0 {
			valid << false
		} else if idx >= b.len {
			return error('series.ValidityBitmap.take: index ${idx} out of range [0, ${b.len})')
		} else {
			valid << b.is_valid(idx)
		}
	}
	return ValidityBitmap.from_bools(valid)
}
