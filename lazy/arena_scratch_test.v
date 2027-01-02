module lazy

struct QueryBatchAccum {
mut:
	matched int
	buf_ptr voidptr
}

fn test_query_scratch_bounded_batches() {
	mut scratch := QueryScratch.new(32 * 1024)
	defer {
		scratch.free()
	}
	mut acc := QueryBatchAccum{}
	mut initial_cap := 0
	for batch in 0 .. 150 {
		scratch.eval_batch(mut acc, fn (mut state QueryBatchAccum) {
			mask := []bool{len: 256, init: index % 2 == 0}
			for keep in mask {
				if keep {
					state.matched++
				}
			}
		})
		if batch == 0 {
			assert scratch.used() > 0
			initial_cap = scratch.capacity()
		}
		scratch.reset()
		assert scratch.used() == 0
	}
	assert scratch.capacity() == initial_cap
	assert acc.matched == 150 * 128
}

fn test_query_scratch_temp_scope_reclaims() {
	mut scratch := QueryScratch.new(32 * 1024)
	defer {
		scratch.free()
	}
	mut acc := QueryBatchAccum{}
	scratch.eval_batch(mut acc, fn (mut state QueryBatchAccum) {
		cols := []f64{len: 32, init: f64(index)}
		state.buf_ptr = cols.data
	})
	assert scratch.owns(acc.buf_ptr)
	baseline := scratch.used()

	scratch.temp_scope(mut acc, fn (mut state QueryBatchAccum) {
		tmp := []f64{len: 512, init: f64(index)}
		state.matched = tmp.len
	})
	assert acc.matched == 512
	assert scratch.used() == baseline
}
