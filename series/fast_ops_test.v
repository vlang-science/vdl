module series

import math

fn approx_eq(a f64, b f64, tol f64) bool {
	diff := math.abs(a - b)
	scale := math.max(1.0, math.max(math.abs(a), math.abs(b)))
	return diff <= tol * scale
}

fn test_fast_aggs_dense_and_nullable() ! {
	vals := [1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0]
	s := new_f64('x', vals)
	assert approx_eq(s.sum()!, 28.0, 1e-13)
	assert approx_eq(s.mean()!, 4.0, 1e-13)
	assert approx_eq(s.min()!, 1.0, 1e-13)
	assert approx_eq(s.max()!, 7.0, 1e-13)
	assert approx_eq(s.std()!, math.sqrt(28.0 / 6.0), 1e-12)

	sn := new_f64_nullable('xn', [1.0, 999.0, 3.0, 5.0], [true, false, true, true])!
	assert approx_eq(sn.sum()!, 9.0, 1e-13)
	assert approx_eq(sn.mean()!, 3.0, 1e-13)
	assert approx_eq(sn.min()!, 1.0, 1e-13)
	assert approx_eq(sn.max()!, 5.0, 1e-13)
	assert approx_eq(sn.std()!, 2.0, 1e-13)

	// Non-finite fallback still rejects cleanly
	s_nan := new_f64('nan', [1.0, math.nan(), 3.0])
	if _ := s_nan.mean() {
		assert false, 'expected error for NaN mean'
	}
	if _ := s_nan.min() {
		assert false, 'expected error for NaN min'
	}
	if _ := s_nan.max() {
		assert false, 'expected error for NaN max'
	}
}

fn test_clip_cumsum_and_rolling_mean() ! {
	s := new_f64('v', [-5.0, 0.0, 2.0, 4.0, 10.0])
	c := s.clip(0.0, 5.0)!
	assert c.f64_data == [0.0, 0.0, 2.0, 4.0, 5.0]

	cs := s.cum_sum()!
	assert cs.f64_data == [-5.0, -5.0, -3.0, 1.0, 11.0]

	rm := s.rolling_mean(3)!
	assert rm.is_null(0)
	assert rm.is_null(1)
	assert approx_eq(rm.get_f64(2)!, -1.0, 1e-13)
	assert approx_eq(rm.get_f64(3)!, 2.0, 1e-13)
	assert approx_eq(rm.get_f64(4)!, 16.0 / 3.0, 1e-13)

	// Nullable rolling_mean
	sn := new_f64_nullable('vn', [2.0, 0.0, 4.0, 6.0], [true, false, true, true])!
	rmn := sn.rolling_mean(2)!
	assert rmn.is_null(0)
	assert approx_eq(rmn.get_f64(1)!, 2.0, 1e-13)
	assert approx_eq(rmn.get_f64(2)!, 4.0, 1e-13)
	assert approx_eq(rmn.get_f64(3)!, 5.0, 1e-13)

	if _ := s.rolling_mean(0) {
		assert false, 'expected error for window <= 0'
	}
	if _ := s.clip(5.0, 1.0) {
		assert false, 'expected error for lower > upper'
	}
}
