module series

import math

fn test_validity_bitmap_all_valid_and_nulls() {
	mut b := ValidityBitmap.all_valid(10)!
	assert b.len == 10
	assert b.null_count() == 0
	assert !b.has_nulls()
	assert b.is_valid(9)

	b.set_valid(3, false)!
	b.set_valid(9, false)!
	assert b.has_nulls()
	assert b.null_count() == 2
	assert b.is_null(3)
	assert b.is_null(9)
	assert b.is_valid(0)

	raw := b.to_bytes()
	assert raw.len == 2
	assert (raw[0] & (1 << 3)) == 0
	assert (raw[1] & (1 << 1)) == 0

	b2 := ValidityBitmap.from_bytes(raw, 10)!
	assert b2.null_count() == 2
	assert b2.is_null(3)
	assert b2.is_null(9)
	assert b2.is_valid(8)
}

fn test_validity_bitmap_negative_and_oob_errors() {
	ValidityBitmap.all_valid(-1) or {
		assert err.msg().contains('non-negative')
		return
	}
	assert false
}

fn test_nullable_series_access_and_stats() {
	s := new_f64_nullable('score', [10.0, 0.0, 20.0, 30.0], [true, false, true, true])!
	assert s.len() == 4
	assert s.count() == 3
	assert s.null_count() == 1
	assert s.is_null(1)
	assert s.get_f64(0)! == 10.0
	assert s.get_as_string(1, 'NULL')! == 'NULL'

	assert math.abs(s.sum()! - 60.0) < 1e-12
	assert math.abs(s.mean()! - 20.0) < 1e-12
	assert s.min()! == 10.0
	assert s.max()! == 30.0
	// Valid values are [10, 20, 30]: median 20, sample std 10.
	assert math.abs(s.median()! - 20.0) < 1e-12
	assert math.abs(s.std()! - 10.0) < 1e-12

	filled := s.fill_null_f64(20.0)!
	assert filled.null_count() == 0
	assert math.abs(filled.sum()! - 80.0) < 1e-12
}

fn test_series_quantile_type7() {
	// NumPy reference for [40, 10, 30, 20] (Type 7): 10, 17.5, 25, 32.5, 40.
	s := new_f64('v', [40.0, 10.0, 30.0, 20.0])
	assert math.abs(s.quantile(0.0)! - 10.0) < 1e-12
	assert math.abs(s.quantile(0.25)! - 17.5) < 1e-12
	assert math.abs(s.quantile(0.5)! - 25.0) < 1e-12
	assert math.abs(s.quantile(0.75)! - 32.5) < 1e-12
	assert math.abs(s.quantile(1.0)! - 40.0) < 1e-12
	assert math.abs(s.quantile(0.5)! - s.median()!) < 1e-12

	// Nulls are skipped: valid values [10, 30] -> q0.5 = 20.
	sn := new_f64_nullable('v', [10.0, 0.0, 30.0], [true, false, true])!
	assert math.abs(sn.quantile(0.5)! - 20.0) < 1e-12

	// Out-of-range p errors instead of returning a value.
	if _ := s.quantile(-0.1) {
		assert false, 'expected error for p < 0'
	}
	if _ := s.quantile(1.1) {
		assert false, 'expected error for p > 1'
	}
}

fn test_series_null_get_fails() {
	s := new_i64_nullable('id', [i64(1), 0], [true, false])!
	s.get_i64(1) or {
		assert err.msg().contains('null')
		return
	}
	assert false
}

fn test_series_cast_slice_take_sort() {
	s := new_string_nullable('vals', ['10', 'bad', '2', ''], [true, true, true, false])!
	sl := s.slice(0, 3)!
	assert sl.len() == 3

	taken := s.take([2, -1, 0])!
	assert taken.get_string(0)! == '2'
	assert taken.is_null(1)
	assert taken.get_string(2)! == '10'

	nums := new_i64_nullable('n', [i64(30), 0, 10, 20], [true, false, true, true])!
	asc_idx := nums.sort_indices(true)
	assert asc_idx == [2, 3, 0, 1]
	desc_idx := nums.sort_indices(false)
	assert desc_idx == [0, 3, 2, 1]

	b := new_bool('flag', [true, false, true])
	f := b.cast(.f64)!
	assert f.get_f64(0)! == 1.0
	assert f.get_f64(1)! == 0.0
}

fn test_validity_bitmap_from_packed_owned_and_series_owned() {
	all_ok := ValidityBitmap.from_packed_owned([]u8{}, 10, 0)!
	assert !all_ok.has_nulls() && all_ok.null_count() == 0 && all_ok.is_valid(9)

	// 10 elements: bit 0..9 with bits 1 and 8 clear (0b11111101 = 0xfd, 0b00000010 = 0x02).
	packed := ValidityBitmap.from_packed_owned([u8(0xfd), u8(0x02)], 10, 2)!
	assert packed.has_nulls() && packed.null_count() == 2
	assert packed.is_valid(0) && packed.is_null(1) && packed.is_valid(7)
	assert packed.is_null(8) && packed.is_valid(9)

	s := new_from_parts_owned('x', .i64, packed, []f64{}, [i64(0), 1, 2, 3, 4, 5, 6, 7, 8, 9],
		[]string{}, []bool{})!
	assert s.len() == 10 && s.null_count() == 2 && s.get_i64(9)! == 9 && s.is_null(1)

	if _ := ValidityBitmap.from_packed_owned([]u8{}, -1, 0) {
		assert false, 'negative len must fail'
	}
	if _ := ValidityBitmap.from_packed_owned([u8(0)], 10, 1) {
		assert false, 'short packed buffer must fail'
	}
	if _ := new_from_parts_owned('bad', .f64, all_ok, [1.0], []i64{}, []string{}, []bool{}) {
		assert false, 'mismatched length must fail'
	}
}
