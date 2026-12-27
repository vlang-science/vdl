module frame

import math
import strings
import vdl.series
import vsl.fit
import vsl.stats

// Field describes a named, typed column in a DataFrame Schema.
pub struct Field {
pub:
	name     string
	dtype    series.DType
	nullable bool
}

// Schema holds the ordered list of Fields for a DataFrame.
pub struct Schema {
pub:
	fields []Field
}

// len returns the number of fields in the Schema.
@[inline]
pub fn (s Schema) len() int {
	return s.fields.len
}

// names returns all field names in schema order.
pub fn (s Schema) names() []string {
	mut out := []string{cap: s.fields.len}
	for f in s.fields {
		out << f.name
	}
	return out
}

// has_field returns true if a field named `name` exists in the Schema.
pub fn (s Schema) has_field(name string) bool {
	for f in s.fields {
		if f.name == name {
			return true
		}
	}
	return false
}

// field returns the Field matching `name`, or an error if absent.
pub fn (s Schema) field(name string) !Field {
	for f in s.fields {
		if f.name == name {
			return f
		}
	}
	return error('frame.Schema.field: unknown column `${name}`')
}

// str returns a compact human-readable schema representation.
pub fn (s Schema) str() string {
	mut parts := []string{cap: s.fields.len}
	for f in s.fields {
		null_mark := if f.nullable { '?' } else { '' }
		parts << '${f.name}: ${f.dtype}${null_mark}'
	}
	return 'Schema(' + parts.join(', ') + ')'
}

// RowView provides zero-allocation read access to a single row in a DataFrame.
pub struct RowView {
	df  &DataFrame
	row int
}

// is_null returns true if column `name` at this row is null or missing.
pub fn (r RowView) is_null(name string) bool {
	idx := r.df.col_index[name] or { return true }
	return r.df.columns[idx].is_null(r.row)
}

// get_f64 returns the `f64` value for column `name` at this row.
pub fn (r RowView) get_f64(name string) !f64 {
	idx := r.df.col_index[name] or { return error('frame.RowView: unknown column `${name}`') }
	return r.df.columns[idx].get_f64(r.row)
}

// get_i64 returns the `i64` value for column `name` at this row.
pub fn (r RowView) get_i64(name string) !i64 {
	idx := r.df.col_index[name] or { return error('frame.RowView: unknown column `${name}`') }
	return r.df.columns[idx].get_i64(r.row)
}

// get_string returns the `string` value for column `name` at this row.
pub fn (r RowView) get_string(name string) !string {
	idx := r.df.col_index[name] or { return error('frame.RowView: unknown column `${name}`') }
	return r.df.columns[idx].get_string(r.row)
}

// get_bool returns the `bool` value for column `name` at this row.
pub fn (r RowView) get_bool(name string) !bool {
	idx := r.df.col_index[name] or { return error('frame.RowView: unknown column `${name}`') }
	return r.df.columns[idx].get_bool(r.row)
}

// AggOp selects the aggregation function for `group_by`.
pub enum AggOp {
	sum
	mean
	min
	max
	count
	median
	std
}

// str returns the canonical lowercase name of an AggOp.
pub fn (op AggOp) str() string {
	return match op {
		.sum { 'sum' }
		.mean { 'mean' }
		.min { 'min' }
		.max { 'max' }
		.count { 'count' }
		.median { 'median' }
		.std { 'std' }
	}
}

// AggSpec specifies one aggregation over `column` using `op` with optional `alias`.
pub struct AggSpec {
pub:
	column string
	op     AggOp
	alias  string
}

// output_name returns `alias` if non-empty, otherwise `<column>_<op>`.
pub fn (a AggSpec) output_name() string {
	if a.alias.len > 0 {
		return a.alias
	}
	return '${a.column}_${a.op}'
}

// JoinKind selects the relational join strategy.
pub enum JoinKind {
	inner
	left
	outer
}

// JoinOptions configures DataFrame join behavior.
@[params]
pub struct JoinOptions {
pub:
	how          JoinKind = .inner
	right_suffix string   = '_right'
}

// DataFrame is an immutable-style columnar table backed by typed `series.Series`.
pub struct DataFrame {
	col_index map[string]int
	nrows     int
pub:
	columns []series.Series
}

// new constructs a DataFrame from a non-empty slice of equal-length Series.
pub fn new(columns []series.Series) !DataFrame {
	if columns.len == 0 {
		return error('frame.new: at least one column is required')
	}
	mut index := map[string]int{}
	expected_len := columns[0].len()
	mut copied := []series.Series{cap: columns.len}
	for i, col in columns {
		if col.name.trim_space().len == 0 {
			return error('frame.new: column at index ${i} has an empty name')
		}
		if col.name in index {
			return error('frame.new: duplicate column `${col.name}`')
		}
		if col.len() != expected_len {
			return error('frame.new: column `${col.name}` has ${col.len()} rows, expected ${expected_len}')
		}
		index[col.name] = i
		copied << col.clone()
	}
	return DataFrame{
		col_index: index
		nrows:     expected_len
		columns:   copied
	}
}

// new_owned constructs a DataFrame from a non-empty slice of equal-length
// Series, taking ownership of `columns` without cloning each Series.
pub fn new_owned(columns []series.Series) !DataFrame {
	if columns.len == 0 {
		return error('frame.new_owned: at least one column is required')
	}
	mut index := map[string]int{}
	expected_len := columns[0].len()
	for i, col in columns {
		if col.name.trim_space().len == 0 {
			return error('frame.new_owned: column at index ${i} has an empty name')
		}
		if col.name in index {
			return error('frame.new_owned: duplicate column `${col.name}`')
		}
		if col.len() != expected_len {
			return error('frame.new_owned: column `${col.name}` has ${col.len()} rows, expected ${expected_len}')
		}
		index[col.name] = i
	}
	return DataFrame{
		col_index: index
		nrows:     expected_len
		columns:   columns
	}
}

// empty creates a zero-row DataFrame matching `schema`.
pub fn empty(schema Schema) !DataFrame {
	if schema.fields.len == 0 {
		return error('frame.empty: schema must contain at least one field')
	}
	mut cols := []series.Series{cap: schema.fields.len}
	for f in schema.fields {
		cols << match f.dtype {
			.f64 { series.new_f64(f.name, []f64{}) }
			.i64 { series.new_i64(f.name, []i64{}) }
			.string { series.new_string(f.name, []string{}) }
			.bool { series.new_bool(f.name, []bool{}) }
		}
	}
	return new(cols)
}

// schema returns the Schema inferred from the DataFrame's columns and nullability.
pub fn (df DataFrame) schema() Schema {
	mut fields := []Field{cap: df.columns.len}
	for col in df.columns {
		fields << Field{
			name:     col.name
			dtype:    col.dtype
			nullable: col.has_nulls()
		}
	}
	return Schema{
		fields: fields
	}
}

// height returns the number of rows in the DataFrame.
@[inline]
pub fn (df DataFrame) height() int {
	return df.nrows
}

// width returns the number of columns in the DataFrame.
@[inline]
pub fn (df DataFrame) width() int {
	return df.columns.len
}

// shape returns `(height, width)`.
@[inline]
pub fn (df DataFrame) shape() (int, int) {
	return df.nrows, df.columns.len
}

// column_names returns the column names in order.
pub fn (df DataFrame) column_names() []string {
	mut names := []string{cap: df.columns.len}
	for col in df.columns {
		names << col.name
	}
	return names
}

// has_column returns true if `name` exists in the DataFrame.
@[inline]
pub fn (df DataFrame) has_column(name string) bool {
	return name in df.col_index
}

// column_index returns the positional index of `name` without cloning the column.
@[inline]
pub fn (df DataFrame) column_index(name string) !int {
	return df.col_index[name] or {
		return error('frame.DataFrame.column_index: unknown column `${name}`')
	}
}

// column returns a copy of the named Series, or an error if missing.
pub fn (df DataFrame) column(name string) !series.Series {
	idx := df.col_index[name] or { return error('frame.DataFrame.column: unknown column `${name}`') }
	return df.columns[idx].clone()
}

// column_at returns the Series at positional index `idx`.
pub fn (df DataFrame) column_at(idx int) !series.Series {
	if idx < 0 || idx >= df.columns.len {
		return error('frame.DataFrame.column_at: index ${idx} out of range [0, ${df.columns.len})')
	}
	return df.columns[idx].clone()
}

// slice returns a DataFrame covering `[start .. start + count)`.
pub fn (df DataFrame) slice(start int, count int) !DataFrame {
	if start < 0 || count < 0 || start + count > df.nrows {
		return error('frame.DataFrame.slice: invalid range [${start}, ${start + count}) for nrows=${df.nrows}')
	}
	mut cols := []series.Series{cap: df.columns.len}
	for col in df.columns {
		cols << col.slice(start, count)!
	}
	return DataFrame{
		col_index: df.col_index.clone()
		nrows:     count
		columns:   cols
	}
}

// head returns up to the first `n` rows.
pub fn (df DataFrame) head(n int) DataFrame {
	if n <= 0 || df.nrows == 0 {
		return df.slice(0, 0) or { df }
	}
	count := if n < df.nrows { n } else { df.nrows }
	return df.slice(0, count) or { df }
}

// tail returns up to the last `n` rows.
pub fn (df DataFrame) tail(n int) DataFrame {
	if n <= 0 || df.nrows == 0 {
		return df.slice(0, 0) or { df }
	}
	count := if n < df.nrows { n } else { df.nrows }
	start := df.nrows - count
	return df.slice(start, count) or { df }
}

// take gathers rows at `indices` (negative index `< 0` produces nulls across all columns).
pub fn (df DataFrame) take(indices []int) !DataFrame {
	mut cols := []series.Series{cap: df.columns.len}
	for col in df.columns {
		cols << col.take(indices)!
	}
	return DataFrame{
		col_index: df.col_index.clone()
		nrows:     indices.len
		columns:   cols
	}
}

// select returns a DataFrame projected onto `names` in the requested order.
pub fn (df DataFrame) select(names []string) !DataFrame {
	if names.len == 0 {
		return error('frame.DataFrame.select: at least one column is required')
	}
	mut cols := []series.Series{cap: names.len}
	for name in names {
		idx := df.col_index[name] or {
			return error('frame.DataFrame.select: unknown column `${name}`')
		}
		cols << df.columns[idx].clone()
	}
	return new(cols)
}

// drop returns a DataFrame excluding the listed column names.
pub fn (df DataFrame) drop(names []string) !DataFrame {
	mut drop_set := map[string]bool{}
	for name in names {
		if name !in df.col_index {
			return error('frame.DataFrame.drop: unknown column `${name}`')
		}
		drop_set[name] = true
	}
	mut kept := []series.Series{cap: df.columns.len}
	for col in df.columns {
		if col.name !in drop_set {
			kept << col.clone()
		}
	}
	if kept.len == 0 {
		return error('frame.DataFrame.drop: cannot drop all columns')
	}
	return new(kept)
}

// with_column adds a new Series or replaces an existing Series with the same name.
pub fn (df DataFrame) with_column(col series.Series) !DataFrame {
	if col.name.trim_space().len == 0 {
		return error('frame.DataFrame.with_column: column name must not be empty')
	}
	if col.len() != df.nrows {
		return error('frame.DataFrame.with_column: column `${col.name}` has ${col.len()} rows, expected ${df.nrows}')
	}
	mut cols := []series.Series{cap: df.columns.len + 1}
	mut replaced := false
	for existing in df.columns {
		if existing.name == col.name {
			cols << col.clone()
			replaced = true
		} else {
			cols << existing.clone()
		}
	}
	if !replaced {
		cols << col.clone()
	}
	return new(cols)
}

// filter_mask retains only rows where `mask[i]` is true.
pub fn (df DataFrame) filter_mask(mask []bool) !DataFrame {
	if mask.len != df.nrows {
		return error('frame.DataFrame.filter_mask: mask len (${mask.len}) != height (${df.nrows})')
	}
	mut indices := []int{cap: df.nrows}
	for i, keep in mask {
		if keep {
			indices << i
		}
	}
	return df.take(indices)
}

// filter evaluates `pred` for every row and returns a DataFrame of matching rows.
pub fn (df DataFrame) filter(pred fn (RowView) bool) !DataFrame {
	mut indices := []int{cap: df.nrows}
	for i in 0 .. df.nrows {
		view := RowView{
			df:  &df
			row: i
		}
		if pred(view) {
			indices << i
		}
	}
	return df.take(indices)
}

// sort returns a DataFrame sorted by column `by` (`asc` ascending/descending), nulls last.
pub fn (df DataFrame) sort(by string, asc bool) !DataFrame {
	idx := df.col_index[by] or { return error('frame.DataFrame.sort: unknown column `${by}`') }
	order := df.columns[idx].sort_indices(asc)
	return df.take(order)
}

// LinearFit is the result of an ordinary least squares fit `y ~ intercept
// + slope * x` over the pairwise-valid rows of two columns.
pub struct LinearFit {
pub:
	intercept       f64
	slope           f64
	sigma_intercept f64
	sigma_slope     f64
	chi2            f64
	r2              f64
	n               int
}

// linear_regression fits `y ~ x` by least squares, delegating the fit to
// `vsl.fit.linear_sigma` (errors-on-y model). Rows where either column is
// null are dropped pairwise. Errors on unknown or non-numeric columns,
// fewer than two valid pairs, or zero variance in `x`.
pub fn (df DataFrame) linear_regression(x string, y string) !LinearFit {
	xc := df.column(x) or {
		return error('frame.DataFrame.linear_regression: unknown column `${x}`')
	}
	yc := df.column(y) or {
		return error('frame.DataFrame.linear_regression: unknown column `${y}`')
	}
	if xc.dtype != .f64 && xc.dtype != .i64 {
		return error('frame.DataFrame.linear_regression: column `${x}` must be numeric, got ${xc.dtype}')
	}
	if yc.dtype != .f64 && yc.dtype != .i64 {
		return error('frame.DataFrame.linear_regression: column `${y}` must be numeric, got ${yc.dtype}')
	}
	mut xs := []f64{cap: df.nrows}
	mut ys := []f64{cap: df.nrows}
	for r in 0 .. df.nrows {
		if xc.is_valid(r) && yc.is_valid(r) {
			xs << xc.get_numeric_f64(r)!
			ys << yc.get_numeric_f64(r)!
		}
	}
	if xs.len < 2 {
		return error('frame.DataFrame.linear_regression: need at least two pairwise-valid rows, got ${xs.len}')
	}
	mut x_mean := 0.0
	for v in xs {
		x_mean += v
	}
	x_mean /= f64(xs.len)
	mut sxx := 0.0
	for v in xs {
		sxx += (v - x_mean) * (v - x_mean)
	}
	if sxx == 0.0 {
		return error('frame.DataFrame.linear_regression: column `${x}` has zero variance')
	}
	a, b, sigma_a, sigma_b, chi_2 := fit.linear_sigma(xs, ys)
	mut y_mean := 0.0
	for v in ys {
		y_mean += v
	}
	y_mean /= f64(ys.len)
	mut ss_tot := 0.0
	for v in ys {
		ss_tot += (v - y_mean) * (v - y_mean)
	}
	// ss_tot == 0 (constant y) implies chi_2 == 0 via the fit; report R² 1.
	r2 := if ss_tot > 0.0 { 1.0 - chi_2 / ss_tot } else { 1.0 }
	return LinearFit{
		intercept:       a
		slope:           b
		sigma_intercept: sigma_a
		sigma_slope:     sigma_b
		chi2:            chi_2
		r2:              r2
		n:               xs.len
	}
}

// top_k returns the `k` rows with the largest values in column `by`, in
// descending order. Rows where `by` is null are never returned; `k` larger
// than the number of non-null rows returns all of them. Ties keep the
// original row order (the `sort_indices` ordering).
pub fn (df DataFrame) top_k(by string, k int) !DataFrame {
	return df.extreme_k(by, k, false, 'top_k')
}

// bottom_k returns the `k` rows with the smallest values in column `by`, in
// ascending order. Null exclusion and tie behavior match `top_k`.
pub fn (df DataFrame) bottom_k(by string, k int) !DataFrame {
	return df.extreme_k(by, k, true, 'bottom_k')
}

fn (df DataFrame) extreme_k(by string, k int, asc bool, op string) !DataFrame {
	idx := df.col_index[by] or {
		return error('frame.DataFrame.${op}: unknown column `${by}`')
	}
	if k < 0 {
		return error('frame.DataFrame.${op}: k must be >= 0, got ${k}')
	}
	col := df.columns[idx]
	order := col.sort_indices(asc)
	mut picked := []int{cap: k}
	for r in order {
		if picked.len >= k {
			break
		}
		if !col.is_null(r) {
			picked << r
		}
	}
	return df.take(picked)
}

fn encode_group_key(key_cols []series.Series, row int) string {
	if key_cols.len == 1 {
		c := key_cols[0]
		if c.is_null(row) {
			return '\x00N'
		}
		return match c.dtype {
			.string { '\x01S' + c.str_data[row] }
			.i64 { '\x01I${c.i64_data[row]}' }
			.f64 { '\x01F${c.f64_data[row]}' }
			.bool {
				if c.bool_data[row] { '\x01B1' } else { '\x01B0' }
			}
		}
	}
	mut sb := strings.new_builder(32)
	for i, c in key_cols {
		if i > 0 {
			sb.write_u8(0x1f)
		}
		if c.is_null(row) {
			sb.write_string('\x00N')
		} else {
			match c.dtype {
				.string {
					sb.write_string('\x01S')
					sb.write_string(c.str_data[row])
				}
				.i64 {
					sb.write_string('\x01I')
					sb.write_string('${c.i64_data[row]}')
				}
				.f64 {
					sb.write_string('\x01F')
					sb.write_string('${c.f64_data[row]}')
				}
				.bool {
					sb.write_string(if c.bool_data[row] { '\x01B1' } else { '\x01B0' })
				}
			}
		}
	}
	return sb.str()
}

struct StrGroupTable {
mut:
	keys     []string
	hashes   []u64
	gids     []int
	mask     u64
	count    int
	null_gid int = -1
}

fn new_str_group_table(initial_cap int) StrGroupTable {
	mut cap := 64
	for cap < initial_cap {
		cap *= 2
	}
	return StrGroupTable{
		keys:   []string{len: cap}
		hashes: []u64{len: cap}
		gids:   []int{len: cap, init: -1}
		mask:   u64(cap - 1)
	}
}

@[direct_array_access; inline]
fn hash_str_fnv1a(s string) u64 {
	mut h := u64(0xcbf29ce484222325)
	for i in 0 .. s.len {
		h ^= u64(s[i])
		h *= u64(0x100000001b3)
	}
	return h
}

@[direct_array_access]
fn (mut t StrGroupTable) rehash() {
	new_cap := t.gids.len * 2
	new_mask := u64(new_cap - 1)
	mut new_keys := []string{len: new_cap}
	mut new_hashes := []u64{len: new_cap}
	mut new_gids := []int{len: new_cap, init: -1}
	for i in 0 .. t.gids.len {
		gid := t.gids[i]
		if gid < 0 {
			continue
		}
		h := t.hashes[i]
		mut slot := int(h & new_mask)
		for new_gids[slot] >= 0 {
			slot = int((u64(slot) + 1) & new_mask)
		}
		new_keys[slot] = t.keys[i]
		new_hashes[slot] = h
		new_gids[slot] = gid
	}
	t.keys = new_keys
	t.hashes = new_hashes
	t.gids = new_gids
	t.mask = new_mask
}

@[direct_array_access; inline]
fn (mut t StrGroupTable) get_or_insert(key string, next_gid int) (int, bool) {
	h := hash_str_fnv1a(key)
	mut slot := int(h & t.mask)
	for {
		gid := t.gids[slot]
		if gid < 0 {
			t.keys[slot] = key
			t.hashes[slot] = h
			t.gids[slot] = next_gid
			t.count++
			if t.count * 2 >= t.gids.len {
				t.rehash()
			}
			return next_gid, true
		}
		if t.hashes[slot] == h && t.keys[slot].len == key.len
			&& (t.keys[slot].str == key.str || t.keys[slot] == key) {
			return gid, false
		}
		slot = int((u64(slot) + 1) & t.mask)
	}
	return next_gid, false
}

struct I64GroupTable {
mut:
	keys     []i64
	gids     []int
	mask     u64
	count    int
	null_gid int = -1
}

fn new_i64_group_table(initial_cap int) I64GroupTable {
	mut cap := 64
	for cap < initial_cap {
		cap *= 2
	}
	return I64GroupTable{
		keys: []i64{len: cap}
		gids: []int{len: cap, init: -1}
		mask: u64(cap - 1)
	}
}

@[inline]
fn hash_i64_mix(k i64) u64 {
	mut h := u64(k)
	h = (h ^ (h >> 30)) * u64(0xbf58476d1ce4e5b9)
	h = (h ^ (h >> 27)) * u64(0x94d049bb133111eb)
	return h ^ (h >> 31)
}

@[direct_array_access]
fn (mut t I64GroupTable) rehash() {
	new_cap := t.gids.len * 2
	new_mask := u64(new_cap - 1)
	mut new_keys := []i64{len: new_cap}
	mut new_gids := []int{len: new_cap, init: -1}
	for i in 0 .. t.gids.len {
		gid := t.gids[i]
		if gid < 0 {
			continue
		}
		k := t.keys[i]
		mut slot := int(hash_i64_mix(k) & new_mask)
		for new_gids[slot] >= 0 {
			slot = int((u64(slot) + 1) & new_mask)
		}
		new_keys[slot] = k
		new_gids[slot] = gid
	}
	t.keys = new_keys
	t.gids = new_gids
	t.mask = new_mask
}

@[direct_array_access; inline]
fn (mut t I64GroupTable) get_or_insert(key i64, next_gid int) (int, bool) {
	mut slot := int(hash_i64_mix(key) & t.mask)
	for {
		gid := t.gids[slot]
		if gid < 0 {
			t.keys[slot] = key
			t.gids[slot] = next_gid
			t.count++
			if t.count * 2 >= t.gids.len {
				t.rehash()
			}
			return next_gid, true
		}
		if t.keys[slot] == key {
			return gid, false
		}
		slot = int((u64(slot) + 1) & t.mask)
	}
	return next_gid, false
}

struct StreamAggState {
	col      series.Series
	need_sum bool
	need_min bool
	need_max bool
mut:
	counts []i64
	sums   []f64
	corrs  []f64
	mins   []f64
	maxs   []f64
}

fn (mut st StreamAggState) push_group() {
	st.counts << 0
	if st.need_sum {
		st.sums << 0.0
		st.corrs << 0.0
	}
	if st.need_min {
		st.mins << math.inf(1)
	}
	if st.need_max {
		st.maxs << math.inf(-1)
	}
}

@[direct_array_access; inline]
fn (mut st StreamAggState) update(gid int, row int) {
	if st.col.is_null(row) {
		return
	}
	st.counts[gid]++
	if !st.need_sum && !st.need_min && !st.need_max {
		return
	}
	v := match st.col.dtype {
		.f64 { st.col.f64_data[row] }
		.i64 { f64(st.col.i64_data[row]) }
		.bool {
			if st.col.bool_data[row] { 1.0 } else { 0.0 }
		}
		.string { 0.0 }
	}
	if st.need_sum {
		s := st.sums[gid]
		t := s + v
		bp := t - s
		st.corrs[gid] += (s - (t - bp)) + (v - bp)
		st.sums[gid] = t
	}
	if st.need_min && v < st.mins[gid] {
		st.mins[gid] = v
	}
	if st.need_max && v > st.maxs[gid] {
		st.maxs[gid] = v
	}
}

// group_by groups rows by `keys` and computes `aggs` (`sum`, `mean`, `min`, `max`, `count`, `median`, `std`).
pub fn (df DataFrame) group_by(keys []string, aggs []AggSpec) !DataFrame {
	return df.group_by_impl(keys, aggs, []bool{}, false)
}

// group_by_masked groups only rows where `mask[i]` is true by `keys` and computes `aggs`.
pub fn (df DataFrame) group_by_masked(keys []string, aggs []AggSpec, mask []bool) !DataFrame {
	if mask.len != df.nrows {
		return error('frame.DataFrame.group_by_masked: mask len (${mask.len}) != height (${df.nrows})')
	}
	return df.group_by_impl(keys, aggs, mask, true)
}

@[direct_array_access]
fn (df DataFrame) group_by_impl(keys []string, aggs []AggSpec, mask []bool, has_mask bool) !DataFrame {
	if keys.len == 0 {
		return error('frame.DataFrame.group_by: at least one key column is required')
	}
	if aggs.len == 0 {
		return error('frame.DataFrame.group_by: at least one aggregation is required')
	}
	mut key_cols := []series.Series{cap: keys.len}
	for k in keys {
		idx := df.col_index[k] or {
			return error('frame.DataFrame.group_by: unknown key column `${k}`')
		}
		key_cols << df.columns[idx]
	}
	mut agg_cols := []series.Series{cap: aggs.len}
	mut seen_names := map[string]bool{}
	for k in keys {
		seen_names[k] = true
	}
	mut needs_rows := false
	for a in aggs {
		idx := df.col_index[a.column] or {
			return error('frame.DataFrame.group_by: unknown agg column `${a.column}`')
		}
		col := df.columns[idx]
		if a.op != .count && col.dtype == .string {
			return error('frame.DataFrame.group_by: numeric aggregation `${a.op}` cannot run on string column `${a.column}`')
		}
		out_name := a.output_name()
		if out_name in seen_names {
			return error('frame.DataFrame.group_by: duplicate output column `${out_name}`')
		}
		seen_names[out_name] = true
		agg_cols << col
		if a.op == .median || a.op == .std {
			needs_rows = true
		}
	}

	if !needs_rows {
		return df.group_by_streaming(key_cols, aggs, agg_cols, mask, has_mask)
	}

	mut group_rep_row := []int{}
	mut group_rows := [][]int{}

	if key_cols.len == 1 && key_cols[0].dtype == .string {
		kcol := key_cols[0]
		kdata := kcol.str_data
		k_no_nulls := !kcol.has_nulls()
		mut tbl := new_str_group_table(64)
		for r in 0 .. df.nrows {
			if has_mask && !mask[r] {
				continue
			}
			if !k_no_nulls && kcol.is_null(r) {
				if tbl.null_gid < 0 {
					tbl.null_gid = group_rep_row.len
					group_rep_row << r
					group_rows << [r]
				} else {
					group_rows[tbl.null_gid] << r
				}
				continue
			}
			gid, is_new := tbl.get_or_insert(kdata[r], group_rep_row.len)
			if is_new {
				group_rep_row << r
				group_rows << [r]
			} else {
				group_rows[gid] << r
			}
		}
	} else if key_cols.len == 1 && key_cols[0].dtype == .i64 {
		kcol := key_cols[0]
		kdata := kcol.i64_data
		k_no_nulls := !kcol.has_nulls()
		mut tbl := new_i64_group_table(64)
		for r in 0 .. df.nrows {
			if has_mask && !mask[r] {
				continue
			}
			if !k_no_nulls && kcol.is_null(r) {
				if tbl.null_gid < 0 {
					tbl.null_gid = group_rep_row.len
					group_rep_row << r
					group_rows << [r]
				} else {
					group_rows[tbl.null_gid] << r
				}
				continue
			}
			gid, is_new := tbl.get_or_insert(kdata[r], group_rep_row.len)
			if is_new {
				group_rep_row << r
				group_rows << [r]
			} else {
				group_rows[gid] << r
			}
		}
	} else {
		mut group_map := map[string]int{}
		for r in 0 .. df.nrows {
			if has_mask && !mask[r] {
				continue
			}
			gkey := encode_group_key(key_cols, r)
			if gkey in group_map {
				gid := group_map[gkey]
				group_rows[gid] << r
			} else {
				gid := group_rep_row.len
				group_map[gkey] = gid
				group_rep_row << r
				group_rows << [r]
			}
		}
	}

	num_groups := group_rep_row.len
	mut out_cols := []series.Series{cap: key_cols.len + aggs.len}
	for kc in key_cols {
		out_cols << kc.take(group_rep_row)!
	}

	for ai, a in aggs {
		src := agg_cols[ai]
		out_name := a.output_name()
		if a.op == .count {
			mut counts := []i64{len: num_groups}
			for gid, rows in group_rows {
				mut c := i64(0)
				for r in rows {
					if src.is_valid(r) {
						c++
					}
				}
				counts[gid] = c
			}
			out_cols << series.new_i64(out_name, counts)
			continue
		}

		if a.op == .median || a.op == .std {
			// Median and sample std need the group's values materialized;
			// both delegate to `vsl.stats` (no duplicated statistics engine).
			mut ovals := []f64{len: num_groups}
			mut ovalid := []bool{len: num_groups}
			for gid, rows in group_rows {
				mut gvals := []f64{cap: rows.len}
				for r in rows {
					if src.is_null(r) {
						continue
					}
					gvals << src.get_numeric_f64(r)!
				}
				if a.op == .median {
					if gvals.len > 0 {
						ovals[gid] = stats.quantile(gvals, 0.5)!
						ovalid[gid] = true
					}
				} else if gvals.len >= 2 {
					// Sample std (ddof=1); a single valid value stays null,
					// matching pandas/Polars.
					summary := stats.summarize_with_policy(gvals, 1, .reject)!
					ovals[gid] = summary.stddev
					ovalid[gid] = true
				}
			}
			out_cols << series.new_f64_nullable(out_name, ovals, ovalid)!
			continue
		}

		mut vals := []f64{len: num_groups}
		mut valid := []bool{len: num_groups}
		for gid, rows in group_rows {
			mut cnt := 0
			mut sum_acc := 0.0
			mut c_corr := 0.0
			mut min_v := math.inf(1)
			mut max_v := math.inf(-1)
			for r in rows {
				if src.is_null(r) {
					continue
				}
				v := src.get_numeric_f64(r)!
				cnt++
				// Neumaier compensated sum inside group loop
				t := sum_acc + v
				if math.abs(sum_acc) >= math.abs(v) {
					c_corr += (sum_acc - t) + v
				} else {
					c_corr += (v - t) + sum_acc
				}
				sum_acc = t
				if v < min_v {
					min_v = v
				}
				if v > max_v {
					max_v = v
				}
			}
			if cnt == 0 {
				valid[gid] = false
				vals[gid] = 0.0
			} else {
				valid[gid] = true
				total := sum_acc + c_corr
				vals[gid] = match a.op {
					.sum { total }
					.mean { total / f64(cnt) }
					.min { min_v }
					.max { max_v }
					.count { f64(cnt) }
					// Handled by the materialized branch above.
					.median, .std { 0.0 }
				}
			}
		}
		out_cols << series.new_f64_nullable(out_name, vals, valid)!
	}

	return new_owned(out_cols)
}

@[direct_array_access]
fn (df DataFrame) group_by_streaming(key_cols []series.Series, aggs []AggSpec, agg_cols []series.Series, mask []bool, has_mask bool) !DataFrame {
	// Deduplicate source columns across aggregations so e.g. sum/mean/count on
	// the same column accumulate in a single pass.
	mut col_to_state := map[string]int{}
	mut agg_state_idx := []int{len: aggs.len}
	mut states := []StreamAggState{cap: aggs.len}
	for ai, a in aggs {
		sidx := col_to_state[a.column] or {
			idx := states.len
			col_to_state[a.column] = idx
			states << StreamAggState{
				col: agg_cols[ai]
			}
			idx
		}
		agg_state_idx[ai] = sidx
		match a.op {
			.sum, .mean {
				states[sidx] = StreamAggState{
					col:      states[sidx].col
					need_sum: true
					need_min: states[sidx].need_min
					need_max: states[sidx].need_max
				}
			}
			.min {
				states[sidx] = StreamAggState{
					col:      states[sidx].col
					need_sum: states[sidx].need_sum
					need_min: true
					need_max: states[sidx].need_max
				}
			}
			.max {
				states[sidx] = StreamAggState{
					col:      states[sidx].col
					need_sum: states[sidx].need_sum
					need_min: states[sidx].need_min
					need_max: true
				}
			}
			else {}
		}
	}

	mut group_rep_row := []int{cap: 16}

	// Fast specialized path: single string or i64 key + single f64 agg column
	// computing sum/mean/count without min/max.
	if key_cols.len == 1 && states.len == 1 && states[0].col.dtype == .f64 && !states[0].need_min
		&& !states[0].need_max && (key_cols[0].dtype == .string || key_cols[0].dtype == .i64) {
		kcol := key_cols[0]
		vcol := states[0].col
		vdata := vcol.f64_data
		k_no_nulls := !kcol.has_nulls()
		v_no_nulls := !vcol.has_nulls()
		need_sum := states[0].need_sum
		mut counts := []i64{cap: 16}
		mut sums := []f64{cap: 16}
		mut corrs := []f64{cap: 16}
		if kcol.dtype == .string {
			kdata := kcol.str_data
			mut tbl := new_str_group_table(64)
			if k_no_nulls && v_no_nulls && need_sum {
				for r in 0 .. df.nrows {
					if has_mask && !mask[r] {
						continue
					}
					gid, is_new := tbl.get_or_insert(kdata[r], group_rep_row.len)
					if is_new {
						group_rep_row << r
						counts << 0
						sums << 0.0
						corrs << 0.0
					}
					counts[gid]++
					v := vdata[r]
					s := sums[gid]
					t := s + v
					bp := t - s
					corrs[gid] += (s - (t - bp)) + (v - bp)
					sums[gid] = t
				}
			} else {
				for r in 0 .. df.nrows {
					if has_mask && !mask[r] {
						continue
					}
					mut gid := 0
					if !k_no_nulls && kcol.is_null(r) {
						if tbl.null_gid < 0 {
							gid = group_rep_row.len
							tbl.null_gid = gid
							group_rep_row << r
							counts << 0
							if need_sum {
								sums << 0.0
								corrs << 0.0
							}
						} else {
							gid = tbl.null_gid
						}
					} else {
						mut is_new := false
						gid, is_new = tbl.get_or_insert(kdata[r], group_rep_row.len)
						if is_new {
							group_rep_row << r
							counts << 0
							if need_sum {
								sums << 0.0
								corrs << 0.0
							}
						}
					}
					if v_no_nulls || vcol.is_valid(r) {
						counts[gid]++
						if need_sum {
							v := vdata[r]
							s := sums[gid]
							t := s + v
							bp := t - s
							corrs[gid] += (s - (t - bp)) + (v - bp)
							sums[gid] = t
						}
					}
				}
			}
		} else {
			kdata := kcol.i64_data
			mut tbl := new_i64_group_table(64)
			for r in 0 .. df.nrows {
				if has_mask && !mask[r] {
					continue
				}
				mut gid := 0
				if !k_no_nulls && kcol.is_null(r) {
					if tbl.null_gid < 0 {
						gid = group_rep_row.len
						tbl.null_gid = gid
						group_rep_row << r
						counts << 0
						if need_sum {
							sums << 0.0
							corrs << 0.0
						}
					} else {
						gid = tbl.null_gid
					}
				} else {
					mut is_new := false
					gid, is_new = tbl.get_or_insert(kdata[r], group_rep_row.len)
					if is_new {
						group_rep_row << r
						counts << 0
						if need_sum {
							sums << 0.0
							corrs << 0.0
						}
					}
				}
				if v_no_nulls || vcol.is_valid(r) {
					counts[gid]++
					if need_sum {
						v := vdata[r]
						s := sums[gid]
						t := s + v
						bp := t - s
						corrs[gid] += (s - (t - bp)) + (v - bp)
						sums[gid] = t
					}
				}
			}
		}
		states[0].counts = counts
		states[0].sums = sums
		states[0].corrs = corrs
	} else if key_cols.len == 1 && key_cols[0].dtype == .string {
		kcol := key_cols[0]
		kdata := kcol.str_data
		k_no_nulls := !kcol.has_nulls()
		mut tbl := new_str_group_table(64)
		for r in 0 .. df.nrows {
			if has_mask && !mask[r] {
				continue
			}
			mut gid := 0
			if !k_no_nulls && kcol.is_null(r) {
				if tbl.null_gid < 0 {
					gid = group_rep_row.len
					tbl.null_gid = gid
					group_rep_row << r
					for mut st in states {
						st.push_group()
					}
				} else {
					gid = tbl.null_gid
				}
			} else {
				mut is_new := false
				gid, is_new = tbl.get_or_insert(kdata[r], group_rep_row.len)
				if is_new {
					group_rep_row << r
					for mut st in states {
						st.push_group()
					}
				}
			}
			for mut st in states {
				st.update(gid, r)
			}
		}
	} else if key_cols.len == 1 && key_cols[0].dtype == .i64 {
		kcol := key_cols[0]
		kdata := kcol.i64_data
		k_no_nulls := !kcol.has_nulls()
		mut tbl := new_i64_group_table(64)
		for r in 0 .. df.nrows {
			if has_mask && !mask[r] {
				continue
			}
			mut gid := 0
			if !k_no_nulls && kcol.is_null(r) {
				if tbl.null_gid < 0 {
					gid = group_rep_row.len
					tbl.null_gid = gid
					group_rep_row << r
					for mut st in states {
						st.push_group()
					}
				} else {
					gid = tbl.null_gid
				}
			} else {
				mut is_new := false
				gid, is_new = tbl.get_or_insert(kdata[r], group_rep_row.len)
				if is_new {
					group_rep_row << r
					for mut st in states {
						st.push_group()
					}
				}
			}
			for mut st in states {
				st.update(gid, r)
			}
		}
	} else if key_cols.len == 1 && key_cols[0].dtype == .bool {
		kcol := key_cols[0]
		kdata := kcol.bool_data
		k_no_nulls := !kcol.has_nulls()
		mut false_gid := -1
		mut true_gid := -1
		mut null_gid := -1
		for r in 0 .. df.nrows {
			if has_mask && !mask[r] {
				continue
			}
			mut gid := 0
			if !k_no_nulls && kcol.is_null(r) {
				if null_gid < 0 {
					null_gid = group_rep_row.len
					group_rep_row << r
					for mut st in states {
						st.push_group()
					}
				}
				gid = null_gid
			} else if kdata[r] {
				if true_gid < 0 {
					true_gid = group_rep_row.len
					group_rep_row << r
					for mut st in states {
						st.push_group()
					}
				}
				gid = true_gid
			} else {
				if false_gid < 0 {
					false_gid = group_rep_row.len
					group_rep_row << r
					for mut st in states {
						st.push_group()
					}
				}
				gid = false_gid
			}
			for mut st in states {
				st.update(gid, r)
			}
		}
	} else {
		mut group_map := map[string]int{}
		for r in 0 .. df.nrows {
			if has_mask && !mask[r] {
				continue
			}
			gkey := encode_group_key(key_cols, r)
			mut gid := 0
			if gkey in group_map {
				gid = group_map[gkey]
			} else {
				gid = group_rep_row.len
				group_map[gkey] = gid
				group_rep_row << r
				for mut st in states {
					st.push_group()
				}
			}
			for mut st in states {
				st.update(gid, r)
			}
		}
	}

	num_groups := group_rep_row.len
	mut out_cols := []series.Series{cap: key_cols.len + aggs.len}
	for kc in key_cols {
		out_cols << kc.take(group_rep_row)!
	}

	for ai, a in aggs {
		st := states[agg_state_idx[ai]]
		out_name := a.output_name()
		if a.op == .count {
			out_cols << series.new_i64(out_name, st.counts)
			continue
		}
		mut vals := []f64{len: num_groups}
		mut valid := []bool{len: num_groups}
		for gid in 0 .. num_groups {
			cnt := st.counts[gid]
			if cnt == 0 {
				continue
			}
			valid[gid] = true
			vals[gid] = match a.op {
				.sum {
					if math.is_finite(st.sums[gid]) {
						st.sums[gid] + st.corrs[gid]
					} else {
						st.sums[gid]
					}
				}
				.mean {
					total := if math.is_finite(st.sums[gid]) {
						st.sums[gid] + st.corrs[gid]
					} else {
						st.sums[gid]
					}
					total / f64(cnt)
				}
				.min {
					st.mins[gid]
				}
				.max {
					st.maxs[gid]
				}
				else {
					0.0
				}
			}
		}
		out_cols << series.new_f64_nullable(out_name, vals, valid)!
	}
	return new_owned(out_cols)
}

fn encode_join_key(col series.Series, row int) ?string {
	if col.is_null(row) {
		return none
	}
	return match col.dtype {
		.string { 'S:' + col.str_data[row] }
		.i64 { 'I:${col.i64_data[row]}' }
		.f64 { 'F:${col.f64_data[row]}' }
		.bool {
			if col.bool_data[row] { 'B:1' } else { 'B:0' }
		}
	}
}

// join performs a hash `inner`, `left` or full `outer` join on key column
// `on`. For `outer`, right rows without a left match are appended with null
// left columns and the output key column is coalesced from the right key.
pub fn (df DataFrame) join(other DataFrame, on string, opts JoinOptions) !DataFrame {
	l_idx := df.col_index[on] or {
		return error('frame.DataFrame.join: left table missing join key `${on}`')
	}
	r_idx := other.col_index[on] or {
		return error('frame.DataFrame.join: right table missing join key `${on}`')
	}
	l_key := df.columns[l_idx]
	r_key := other.columns[r_idx]
	if l_key.dtype != r_key.dtype {
		return error('frame.DataFrame.join: key `${on}` dtype mismatch (${l_key.dtype} vs ${r_key.dtype})')
	}

	mut right_map := map[string][]int{}
	for r in 0 .. other.nrows {
		if k := encode_join_key(r_key, r) {
			right_map[k] << r
		}
	}

	mut left_take := []int{cap: df.nrows}
	mut right_take := []int{cap: df.nrows}
	mut right_matched := []bool{len: other.nrows}
	for l in 0 .. df.nrows {
		if k := encode_join_key(l_key, l) {
			if matches := right_map[k] {
				for mr in matches {
					left_take << l
					right_take << mr
					right_matched[mr] = true
				}
				continue
			}
		}
		if opts.how == .left || opts.how == .outer {
			left_take << l
			right_take << -1
		}
	}
	if opts.how == .outer {
		for r in 0 .. other.nrows {
			if !right_matched[r] {
				left_take << -1
				right_take << r
			}
		}
	}

	mut out_cols := []series.Series{cap: df.columns.len + other.columns.len - 1}
	mut used_names := map[string]bool{}
	for ci, col in df.columns {
		used_names[col.name] = true
		if opts.how == .outer && ci == l_idx {
			out_cols << coalesce_join_key(l_key, r_key, left_take, right_take)!
		} else {
			out_cols << col.take(left_take)!
		}
	}
	for col in other.columns {
		if col.name == on {
			continue
		}
		mut out_name := col.name
		if out_name in used_names {
			out_name = col.name + opts.right_suffix
		}
		if out_name in used_names {
			return error('frame.DataFrame.join: column name collision on `${out_name}`')
		}
		used_names[out_name] = true
		taken := col.take(right_take)!
		out_cols << taken.with_name(out_name)
	}
	return new(out_cols)
}

// coalesce_join_key builds the outer-join key column: left key values where
// the left row exists, right key values for right-only rows, null where the
// source key itself is null.
fn coalesce_join_key(l_key series.Series, r_key series.Series, left_take []int, right_take []int) !series.Series {
	n := left_take.len
	match l_key.dtype {
		.i64 {
			mut vals := []i64{len: n}
			mut valid := []bool{len: n}
			for i in 0 .. n {
				if left_take[i] >= 0 {
					if !l_key.is_null(left_take[i]) {
						vals[i] = l_key.get_i64(left_take[i])!
						valid[i] = true
					}
				} else if right_take[i] >= 0 && !r_key.is_null(right_take[i]) {
					vals[i] = r_key.get_i64(right_take[i])!
					valid[i] = true
				}
			}
			return series.new_i64_nullable(l_key.name, vals, valid)
		}
		.f64 {
			mut vals := []f64{len: n}
			mut valid := []bool{len: n}
			for i in 0 .. n {
				if left_take[i] >= 0 {
					if !l_key.is_null(left_take[i]) {
						vals[i] = l_key.get_f64(left_take[i])!
						valid[i] = true
					}
				} else if right_take[i] >= 0 && !r_key.is_null(right_take[i]) {
					vals[i] = r_key.get_f64(right_take[i])!
					valid[i] = true
				}
			}
			return series.new_f64_nullable(l_key.name, vals, valid)
		}
		.string {
			mut vals := []string{len: n}
			mut valid := []bool{len: n}
			for i in 0 .. n {
				if left_take[i] >= 0 {
					if !l_key.is_null(left_take[i]) {
						vals[i] = l_key.get_string(left_take[i])!
						valid[i] = true
					}
				} else if right_take[i] >= 0 && !r_key.is_null(right_take[i]) {
					vals[i] = r_key.get_string(right_take[i])!
					valid[i] = true
				}
			}
			return series.new_string_nullable(l_key.name, vals, valid)
		}
		.bool {
			mut vals := []bool{len: n}
			mut valid := []bool{len: n}
			for i in 0 .. n {
				if left_take[i] >= 0 {
					if !l_key.is_null(left_take[i]) {
						vals[i] = l_key.get_bool(left_take[i])!
						valid[i] = true
					}
				} else if right_take[i] >= 0 && !r_key.is_null(right_take[i]) {
					vals[i] = r_key.get_bool(right_take[i])!
					valid[i] = true
				}
			}
			return series.new_bool_nullable(l_key.name, vals, valid)
		}
	}
}

// pretty formats up to `max_rows` rows as a readable ASCII table.
pub fn (df DataFrame) pretty(max_rows int) string {
	limit := if max_rows <= 0 || max_rows > df.nrows { df.nrows } else { max_rows }
	mut widths := []int{cap: df.columns.len}
	for col in df.columns {
		mut w := col.name.len
		header_type := '${col.dtype}'
		if header_type.len > w {
			w = header_type.len
		}
		for r in 0 .. limit {
			cell := col.get_as_string(r, 'null') or { 'null' }
			if cell.len > w {
				w = cell.len
			}
		}
		widths << w
	}

	mut sb := strings.new_builder(256)
	sb.write_string('shape: (${df.nrows}, ${df.columns.len})\n')
	for ci, col in df.columns {
		if ci > 0 {
			sb.write_string(' | ')
		}
		sb.write_string(pad_right(col.name, widths[ci]))
	}
	sb.write_u8(`\n`)
	for ci, col in df.columns {
		if ci > 0 {
			sb.write_string(' | ')
		}
		sb.write_string(pad_right('${col.dtype}', widths[ci]))
	}
	sb.write_u8(`\n`)
	for ci in 0 .. df.columns.len {
		if ci > 0 {
			sb.write_string('-+-')
		}
		sb.write_string('-'.repeat(widths[ci]))
	}
	sb.write_u8(`\n`)
	for r in 0 .. limit {
		for ci, col in df.columns {
			if ci > 0 {
				sb.write_string(' | ')
			}
			cell := col.get_as_string(r, 'null') or { 'null' }
			sb.write_string(pad_right(cell, widths[ci]))
		}
		sb.write_u8(`\n`)
	}
	if limit < df.nrows {
		sb.write_string('... (${df.nrows - limit} more rows)\n')
	}
	return sb.str()
}

fn pad_right(s string, width int) string {
	if s.len >= width {
		return s
	}
	return s + ' '.repeat(width - s.len)
}
