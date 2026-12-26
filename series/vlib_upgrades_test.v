module series

import intern
import math

fn test_simd_sum_and_filters_match_scalar() {
	// Test non-multiple-of-4 lengths (0, 1, 3, 4, 7, 17) to cover SIMD body + scalar tail.
	for n in [1, 3, 4, 7, 17] {
		mut vals := []f64{len: n}
		mut expected_sum := 0.0
		for i in 0 .. n {
			v := f64(i) * 1.5 - 4.0
			vals[i] = v
			expected_sum += v
		}
		s := new_f64('x', vals)
		got_sum := s.simd_sum_f64() or { panic(err) }
		assert math.abs(got_sum - expected_sum) <= 1e-12

		gt := s.filter_gt_f64(0.5) or { panic(err) }
		ge := s.filter_ge_f64(0.5) or { panic(err) }
		lt := s.filter_lt_f64(0.5) or { panic(err) }
		le := s.filter_le_f64(0.5) or { panic(err) }
		for i in 0 .. n {
			assert gt[i] == (vals[i] > 0.5)
			assert ge[i] == (vals[i] >= 0.5)
			assert lt[i] == (vals[i] < 0.5)
			assert le[i] == (vals[i] <= 0.5)
		}
	}

	// Null handling: nulls must evaluate to false in all predicates and be excluded from sum.
	ns := new_f64_nullable('n', [1.0, 99.0, 3.0, 5.0, -2.0, 10.0], [true, false, true, true, true,
		false]) or { panic(err) }
	assert math.abs((ns.simd_sum_f64() or { panic(err) }) - 7.0) <= 1e-12
	assert (ns.filter_gt_f64(2.0) or { panic(err) }) == [false, false, true, true, false, false]
	assert (ns.filter_le_f64(3.0) or { panic(err) }) == [true, false, true, false, true, false]
}

fn test_intern_strings_deduplicates_backing_storage() {
	// Construct freshly allocated distinct string copies for repeated categories.
	mut raw := []string{}
	mut valid := []bool{}
	for i in 0 .. 12 {
		if i % 4 == 3 {
			raw << ''
			valid << false
		} else {
			tag := if i % 2 == 0 { 'alpha' } else { 'beta' }
			raw << tag.clone()
			valid << true
		}
	}
	s := new_string_nullable('cat', raw, valid) or { panic(err) }
	interned := s.intern_strings() or { panic(err) }

	assert interned.len() == s.len()
	assert interned.null_count() == s.null_count()
	// Repeated equal values must share identical canonical storage pointer.
	a0 := interned.get_string(0) or { panic(err) }
	a2 := interned.get_string(2) or { panic(err) }
	a4 := interned.get_string(4) or { panic(err) }
	b1 := interned.get_string(1) or { panic(err) }
	b5 := interned.get_string(5) or { panic(err) }
	assert intern.eq(a0, a2)
	assert a0.str == a2.str
	assert a0.str == a4.str
	assert intern.eq(b1, b5)
	assert b1.str == b5.str
	assert interned.is_null(3)
	assert interned.is_null(7)

	// Non-string column must error cleanly.
	num := new_i64('id', [i64(1), 2])
	if _ := num.intern_strings() {
		assert false, 'intern_strings on i64 must error'
	}
}

fn test_approx_nunique_hyperloglog_and_approx_top_k_space_saving() {
	mut vals := []string{cap: 2000}
	mut valid := []bool{cap: 2000}
	for i in 0 .. 2000 {
		if i % 20 == 0 {
			vals << ''
			valid << false
		} else {
			vals << 'user_${i % 500}'
			valid << true
		}
	}
	s := new_string_nullable('user_id', vals, valid) or { panic(err) }
	est := s.approx_nunique(12) or { panic(err) }
	// Exact distinct count is <= 500; HLL(p=12) standard error is ~1.6%.
	assert est > 430.0 && est < 570.0, 'HLL estimate ${est} out of expected range for ~500 distinct values'

	// Invalid precision must error cleanly.
	if _ := s.approx_nunique(2) {
		assert false
	}

	// SpaceSaving heavy hitters.
	mut events := []string{}
	for _ in 0 .. 120 {
		events << 'click'
	}
	for _ in 0 .. 60 {
		events << 'view'
	}
	for _ in 0 .. 25 {
		events << 'purchase'
	}
	for i in 0 .. 30 {
		events << 'rare_${i}'
	}
	ev := new_string('event', events)
	top2 := ev.approx_top_k(2, 16) or { panic(err) }
	assert top2.len == 2
	assert top2[0].key == 'click'
	assert top2[0].count >= 120
	assert top2[1].key == 'view'
	assert top2[1].count >= 60

	if _ := ev.approx_top_k(2, 0) {
		assert false
	}
}
