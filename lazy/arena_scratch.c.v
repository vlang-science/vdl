module lazy

import arena

// QueryScratch wraps V's standard library `vlib/arena` for bounded-memory scratch
// allocations during lazy query plan evaluation and batch filtering/projection.
@[noinit]
pub struct QueryScratch {
mut:
	backing arena.Arena
}

// QueryScratch.new creates a reusable query-batch scratch arena backed by `vlib/arena`.
// Release resources with `free()` when finished.
pub fn QueryScratch.new(chunk_size int) QueryScratch {
	size := if chunk_size > 0 { chunk_size } else { 64 * 1024 }
	return QueryScratch{
		backing: arena.new(chunk_size: size)
	}
}

// eval_batch executes `work(mut ctx)` with the query scratch arena active on the current thread.
// Call `reset()` between query batches to reuse backing chunks without heap churn.
pub fn (mut s QueryScratch) eval_batch[T](mut ctx T, work fn (mut T)) {
	s.backing.push()
	defer {
		s.backing.pop()
	}
	work(mut ctx)
}

// temp_scope executes `work(mut ctx)` inside a nested temporary arena mark and
// reclaims all transient batch allocations immediately upon return.
pub fn (mut s QueryScratch) temp_scope[T](mut ctx T, work fn (mut T)) {
	mark := s.backing.temp_begin()
	s.backing.push()
	defer {
		s.backing.pop()
		s.backing.temp_end(mark)
	}
	work(mut ctx)
}

// used returns the bytes currently allocated in the query scratch arena.
pub fn (s &QueryScratch) used() int {
	return s.backing.used()
}

// capacity returns the committed capacity of the query scratch arena in bytes.
pub fn (s &QueryScratch) capacity() int {
	return s.backing.capacity()
}

// owns reports whether `ptr` points inside the query scratch arena.
pub fn (s &QueryScratch) owns(ptr voidptr) bool {
	return s.backing.owns(ptr)
}

// reset reclaims all temporary batch allocations while keeping one backing chunk for reuse.
pub fn (mut s QueryScratch) reset() {
	s.backing.reset()
}

// free releases all memory owned by the query scratch arena.
pub fn (mut s QueryScratch) free() {
	s.backing.free()
}
