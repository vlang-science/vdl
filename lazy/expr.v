module lazy

import strings
import vdl.frame
import vdl.series

// BinOp enumerates binary comparison, boolean and arithmetic operators in
// lazy expressions.
pub enum BinOp {
	eq
	ne
	lt
	le
	gt
	ge
	and
	or
	add
	sub
	mul
	div
}

// str returns the symbolic SQL-like operator string.
pub fn (op BinOp) str() string {
	return match op {
		.eq { '==' }
		.ne { '!=' }
		.lt { '<' }
		.le { '<=' }
		.gt { '>' }
		.ge { '>=' }
		.and { 'AND' }
		.or { 'OR' }
		.add { '+' }
		.sub { '-' }
		.mul { '*' }
		.div { '/' }
	}
}

fn (op BinOp) is_arithmetic() bool {
	return op in [.add, .sub, .mul, .div]
}

// UnOp enumerates unary predicates in lazy expressions.
pub enum UnOp {
	not
	is_null
	is_not_null
}

// ColRef references a DataFrame column by name.
pub struct ColRef {
pub:
	name string
}

// LitF64 represents a constant `f64` literal.
pub struct LitF64 {
pub:
	val f64
}

// LitI64 represents a constant `i64` literal.
pub struct LitI64 {
pub:
	val i64
}

// LitStr represents a constant `string` literal.
pub struct LitStr {
pub:
	val string
}

// LitBool represents a constant `bool` literal.
pub struct LitBool {
pub:
	val bool
}

// ExprBox heap-allocates a child `Expr` node safely for recursive expression trees.
@[heap]
pub struct ExprBox {
pub:
	expr Expr
}

// BinaryExpr applies a binary operator to `left` and `right` expressions.
pub struct BinaryExpr {
pub:
	op    BinOp
	left  &ExprBox
	right &ExprBox
}

// UnaryExpr applies a unary operator to `inner`.
pub struct UnaryExpr {
pub:
	op    UnOp
	inner &ExprBox
}

// CastExpr converts the inner expression's values to `target` dtype,
// delegating to `series.Series.cast` at evaluation time.
pub struct CastExpr {
pub:
	inner  &ExprBox
	target series.DType
}

// Expr is a lazy expression AST node used for predicates and optimizer pushdown.
pub type Expr = ColRef | LitF64 | LitI64 | LitStr | LitBool | BinaryExpr | UnaryExpr | CastExpr

// col constructs a column reference expression.
pub fn col(name string) Expr {
	return ColRef{
		name: name
	}
}

// lit_f64 constructs an `f64` literal expression.
pub fn lit_f64(val f64) Expr {
	return LitF64{
		val: val
	}
}

// lit_i64 constructs an `i64` literal expression.
pub fn lit_i64(val i64) Expr {
	return LitI64{
		val: val
	}
}

// lit_str constructs a `string` literal expression.
pub fn lit_str(val string) Expr {
	return LitStr{
		val: val
	}
}

// lit_bool constructs a `bool` literal expression.
pub fn lit_bool(val bool) Expr {
	return LitBool{
		val: val
	}
}

// eq builds an equality predicate (`left == right`).
pub fn eq(left Expr, right Expr) Expr {
	return BinaryExpr{
		op:    .eq
		left:  &ExprBox{ expr: left }
		right: &ExprBox{ expr: right }
	}
}

// ne builds an inequality predicate (`left != right`).
pub fn ne(left Expr, right Expr) Expr {
	return BinaryExpr{
		op:    .ne
		left:  &ExprBox{ expr: left }
		right: &ExprBox{ expr: right }
	}
}

// lt builds a less-than predicate (`left < right`).
pub fn lt(left Expr, right Expr) Expr {
	return BinaryExpr{
		op:    .lt
		left:  &ExprBox{ expr: left }
		right: &ExprBox{ expr: right }
	}
}

// le builds a less-than-or-equal predicate (`left <= right`).
pub fn le(left Expr, right Expr) Expr {
	return BinaryExpr{
		op:    .le
		left:  &ExprBox{ expr: left }
		right: &ExprBox{ expr: right }
	}
}

// gt builds a greater-than predicate (`left > right`).
pub fn gt(left Expr, right Expr) Expr {
	return BinaryExpr{
		op:    .gt
		left:  &ExprBox{ expr: left }
		right: &ExprBox{ expr: right }
	}
}

// ge builds a greater-than-or-equal predicate (`left >= right`).
pub fn ge(left Expr, right Expr) Expr {
	return BinaryExpr{
		op:    .ge
		left:  &ExprBox{ expr: left }
		right: &ExprBox{ expr: right }
	}
}

// and_expr builds a logical conjunction (`left AND right`).
pub fn and_expr(left Expr, right Expr) Expr {
	return BinaryExpr{
		op:    .and
		left:  &ExprBox{ expr: left }
		right: &ExprBox{ expr: right }
	}
}

// or_expr builds a logical disjunction (`left OR right`).
pub fn or_expr(left Expr, right Expr) Expr {
	return BinaryExpr{
		op:    .or
		left:  &ExprBox{ expr: left }
		right: &ExprBox{ expr: right }
	}
}

// add builds a numeric addition (`left + right`).
pub fn add(left Expr, right Expr) Expr {
	return BinaryExpr{
		op:    .add
		left:  &ExprBox{ expr: left }
		right: &ExprBox{ expr: right }
	}
}

// sub_ builds a numeric subtraction (`left - right`).
pub fn sub_(left Expr, right Expr) Expr {
	return BinaryExpr{
		op:    .sub
		left:  &ExprBox{ expr: left }
		right: &ExprBox{ expr: right }
	}
}

// mul builds a numeric multiplication (`left * right`).
pub fn mul(left Expr, right Expr) Expr {
	return BinaryExpr{
		op:    .mul
		left:  &ExprBox{ expr: left }
		right: &ExprBox{ expr: right }
	}
}

// div builds a numeric division (`left / right`); a zero divisor yields
// null (see `Expr.eval`).
pub fn div(left Expr, right Expr) Expr {
	return BinaryExpr{
		op:    .div
		left:  &ExprBox{ expr: left }
		right: &ExprBox{ expr: right }
	}
}

// cast builds a dtype conversion (`CAST(inner AS target)`), evaluated by
// `series.Series.cast`: null positions are preserved and unconvertible
// values are loud errors, exactly as in the eager API.
pub fn cast(inner Expr, target series.DType) Expr {
	return CastExpr{
		inner:  &ExprBox{ expr: inner }
		target: target
	}
}

// not_expr builds a logical negation (`NOT inner`).
pub fn not_expr(inner Expr) Expr {
	return UnaryExpr{
		op:    .not
		inner: &ExprBox{ expr: inner }
	}
}

// is_null builds a null check predicate (`inner IS NULL`).
pub fn is_null(inner Expr) Expr {
	return UnaryExpr{
		op:    .is_null
		inner: &ExprBox{ expr: inner }
	}
}

// is_not_null builds a non-null check predicate (`inner IS NOT NULL`).
pub fn is_not_null(inner Expr) Expr {
	return UnaryExpr{
		op:    .is_not_null
		inner: &ExprBox{ expr: inner }
	}
}

// str formats the expression tree in a compact readable representation.
pub fn (e Expr) str() string {
	return match e {
		ColRef {
			'col(${e.name})'
		}
		LitF64 {
			'${e.val}'
		}
		LitI64 {
			'${e.val}'
		}
		LitStr {
			"'${e.val}'"
		}
		LitBool {
			if e.val { 'true' } else { 'false' }
		}
		BinaryExpr {
			'(${e.left.expr.str()} ${e.op} ${e.right.expr.str()})'
		}
		UnaryExpr {
			match e.op {
				.not { 'NOT(${e.inner.expr.str()})' }
				.is_null { '(${e.inner.expr.str()} IS NULL)' }
				.is_not_null { '(${e.inner.expr.str()} IS NOT NULL)' }
			}
		}
		CastExpr {
			'CAST(${e.inner.expr.str()} AS ${e.target})'
		}
	}
}

// referenced_columns returns the deduplicated list of column names referenced by `e`.
pub fn (e Expr) referenced_columns() []string {
	mut seen := map[string]bool{}
	mut out := []string{}
	collect_expr_cols(e, mut seen, mut out)
	return out
}

fn collect_expr_cols(e Expr, mut seen map[string]bool, mut out []string) {
	match e {
		ColRef {
			if e.name !in seen {
				seen[e.name] = true
				out << e.name
			}
		}
		BinaryExpr {
			collect_expr_cols(e.left.expr, mut seen, mut out)
			collect_expr_cols(e.right.expr, mut seen, mut out)
		}
		UnaryExpr {
			collect_expr_cols(e.inner.expr, mut seen, mut out)
		}
		CastExpr {
			collect_expr_cols(e.inner.expr, mut seen, mut out)
		}
		else {}
	}
}

// split_conjunctions splits top-level `AND` nodes into a flat slice of predicates.
pub fn split_conjunctions(e Expr) []Expr {
	if e is BinaryExpr && e.op == .and {
		mut out := split_conjunctions(e.left.expr)
		out << split_conjunctions(e.right.expr)
		return out
	}
	return [e]
}

// combine_conjunctions combines multiple predicates with `AND`.
pub fn combine_conjunctions(preds []Expr) ?Expr {
	if preds.len == 0 {
		return none
	}
	mut acc := preds[0]
	for p in preds[1..] {
		acc = and_expr(acc, p)
	}
	return acc
}

@[inline]
fn col_view(df frame.DataFrame, name string) !series.Series {
	idx := df.column_index(name)!
	return df.columns[idx]
}

// eval_mask evaluates a boolean predicate expression across all rows of `df`.
@[direct_array_access]
pub fn (e Expr) eval_mask(df frame.DataFrame) ![]bool {
	n := df.height()
	match e {
		ColRef {
			s := col_view(df, e.name)!
			if s.dtype != .bool {
				return error('lazy.Expr.eval_mask: column `${e.name}` must be bool for bare predicate, got ${s.dtype}')
			}
			mut mask := []bool{len: n}
			if !s.has_nulls() {
				bdata := s.bool_data
				for i in 0 .. n {
					mask[i] = bdata[i]
				}
			} else {
				bdata := s.bool_data
				for i in 0 .. n {
					mask[i] = s.is_valid(i) && bdata[i]
				}
			}
			return mask
		}
		LitBool {
			return []bool{len: n, init: e.val}
		}
		UnaryExpr {
			match e.op {
				.not {
					inner := e.inner.expr.eval_mask(df)!
					mut mask := []bool{len: n}
					for i in 0 .. n {
						mask[i] = !inner[i]
					}
					return mask
				}
				.is_null {
					inner_expr := e.inner.expr
					if inner_expr is ColRef {
						c := col_view(df, inner_expr.name)!
						mut mask := []bool{len: n}
						if c.has_nulls() {
							for i in 0 .. n {
								mask[i] = c.is_null(i)
							}
						}
						return mask
					}
					return error('lazy.Expr.eval_mask: IS NULL expects a column reference')
				}
				.is_not_null {
					inner_expr := e.inner.expr
					if inner_expr is ColRef {
						c := col_view(df, inner_expr.name)!
						if !c.has_nulls() {
							return []bool{len: n, init: true}
						}
						mut mask := []bool{len: n}
						for i in 0 .. n {
							mask[i] = c.is_valid(i)
						}
						return mask
					}
					return error('lazy.Expr.eval_mask: IS NOT NULL expects a column reference')
				}
			}
		}
		BinaryExpr {
			match e.op {
				.and {
					lm := e.left.expr.eval_mask(df)!
					rm := e.right.expr.eval_mask(df)!
					mut mask := []bool{len: n}
					for i in 0 .. n {
						mask[i] = lm[i] && rm[i]
					}
					return mask
				}
				.or {
					lm := e.left.expr.eval_mask(df)!
					rm := e.right.expr.eval_mask(df)!
					mut mask := []bool{len: n}
					for i in 0 .. n {
						mask[i] = lm[i] || rm[i]
					}
					return mask
				}
				else {
					return eval_comparison(df, e.op, e.left.expr, e.right.expr)
				}
			}
		}
		CastExpr {
			s := e.eval_series(df)!
			if s.dtype != .bool {
				return error('lazy.Expr.eval_mask: cast to ${s.dtype} does not evaluate to boolean in `${e.str()}`')
			}
			mut mask := []bool{len: n}
			for i in 0 .. n {
				mask[i] = s.is_valid(i) && s.bool_data[i]
			}
			return mask
		}
		else {
			return error('lazy.Expr.eval_mask: expression `${e.str()}` does not evaluate to boolean')
		}
	}
}

// eval evaluates a numeric expression across all rows of `df`, producing
// an unnamed `f64` nullable Series. Nulls propagate through arithmetic;
// division by a zero divisor yields null (SQL-like). A top-level `cast`
// returns the typed result of `eval_series` instead. Boolean, comparison
// and string expressions are errors here; use `eval_mask` for predicates.
pub fn (e Expr) eval(df frame.DataFrame) !series.Series {
	if e is CastExpr {
		return e.eval_series(df)
	}
	vals, valid := e.eval_numeric(df)!
	return series.new_f64_nullable('', vals, valid)
}

// eval_series evaluates any expression to a typed Series: column
// references keep their column (name included), literals become constant
// columns, arithmetic follows `eval` (`f64`), boolean and comparison
// expressions become non-null `bool` columns (rows where a comparison
// involves a null are false, as in `eval_mask`), and casts delegate to
// `series.Series.cast` (nulls preserved, unconvertible values error).
pub fn (e Expr) eval_series(df frame.DataFrame) !series.Series {
	n := df.height()
	match e {
		ColRef {
			return df.column(e.name)!
		}
		LitF64 {
			return series.new_f64_nullable('', []f64{len: n, init: e.val}, []bool{len: n, init: true})
		}
		LitI64 {
			return series.new_i64_nullable('', []i64{len: n, init: e.val}, []bool{len: n, init: true})
		}
		LitStr {
			return series.new_string_nullable('', []string{len: n, init: e.val}, []bool{len: n, init: true})
		}
		LitBool {
			return series.new_bool_nullable('', []bool{len: n, init: e.val}, []bool{len: n, init: true})
		}
		CastExpr {
			inner := e.inner.expr.eval_series(df)!
			return inner.cast(e.target)!
		}
		BinaryExpr {
			if e.op.is_arithmetic() {
				return e.eval(df)
			}
			mask := e.eval_mask(df)!
			return series.new_bool_nullable('', mask, []bool{len: n, init: true})
		}
		UnaryExpr {
			mask := e.eval_mask(df)!
			return series.new_bool_nullable('', mask, []bool{len: n, init: true})
		}
	}
}

// eval_numeric returns the per-row values and validity of a numeric
// expression (`ColRef` of an `f64`/`i64` column, numeric literals, and
// arithmetic combinations thereof).
fn (e Expr) eval_numeric(df frame.DataFrame) !([]f64, []bool) {
	n := df.height()
	match e {
		ColRef {
			c := col_view(df, e.name)!
			if c.dtype != .f64 && c.dtype != .i64 {
				return error('lazy.Expr.eval: column `${e.name}` must be numeric, got ${c.dtype}')
			}
			mut vals := []f64{len: n}
			mut valid := []bool{len: n}
			for i in 0 .. n {
				if c.is_valid(i) {
					valid[i] = true
					vals[i] = if c.dtype == .f64 { c.f64_data[i] } else { f64(c.i64_data[i]) }
				}
			}
			return vals, valid
		}
		LitF64 {
			return []f64{len: n, init: e.val}, []bool{len: n, init: true}
		}
		LitI64 {
			return []f64{len: n, init: f64(e.val)}, []bool{len: n, init: true}
		}
		CastExpr {
			s := e.eval_series(df)!
			if s.dtype != .f64 && s.dtype != .i64 {
				return error('lazy.Expr.eval: cast to ${s.dtype} is not numeric in `${e.str()}`')
			}
			mut vals := []f64{len: n}
			mut valid := []bool{len: n}
			for i in 0 .. n {
				if s.is_valid(i) {
					valid[i] = true
					vals[i] = if s.dtype == .f64 { s.f64_data[i] } else { f64(s.i64_data[i]) }
				}
			}
			return vals, valid
		}
		BinaryExpr {
			if !e.op.is_arithmetic() {
				return error('lazy.Expr.eval: operator `${e.op}` is not arithmetic')
			}
			lv, lvalid := e.left.expr.eval_numeric(df)!
			rv, rvalid := e.right.expr.eval_numeric(df)!
			mut vals := []f64{len: n}
			mut valid := []bool{len: n}
			for i in 0 .. n {
				if !lvalid[i] || !rvalid[i] {
					continue
				}
				match e.op {
					.add { vals[i] = lv[i] + rv[i] }
					.sub { vals[i] = lv[i] - rv[i] }
					.mul { vals[i] = lv[i] * rv[i] }
					.div {
						if rv[i] == 0.0 {
							continue
						}
						vals[i] = lv[i] / rv[i]
					}
					else { return error('lazy.Expr.eval: operator `${e.op}` is not arithmetic') }
				}
				valid[i] = true
			}
			return vals, valid
		}
		else {
			return error('lazy.Expr.eval: expression `${e.str()}` is not numeric')
		}
	}
}

fn eval_comparison(df frame.DataFrame, op BinOp, left Expr, right Expr) ![]bool {
	n := df.height()
	if left is ColRef && right is ColRef {
		lc := col_view(df, left.name)!
		rc := col_view(df, right.name)!
		mut mask := []bool{len: n}
		for i in 0 .. n {
			if lc.is_null(i) || rc.is_null(i) {
				mask[i] = false
				continue
			}
			mask[i] = compare_series_cells(lc, i, rc, i, op)!
		}
		return mask
	}
	if left is ColRef && !(right is ColRef) && !(right is BinaryExpr) {
		c := col_view(df, left.name)!
		return eval_col_vs_lit(c, op, right, false)
	}
	if right is ColRef && !(left is ColRef) && !(left is BinaryExpr) {
		c := col_view(df, right.name)!
		return eval_col_vs_lit(c, op, left, true)
	}
	// General numeric path: arithmetic expressions and numeric literals on
	// either side. Null on either side compares false, as in the fast paths.
	mut mask := []bool{len: n}
	lv, lvalid := left.eval_numeric(df)!
	rv, rvalid := right.eval_numeric(df)!
	for i in 0 .. n {
		if lvalid[i] && rvalid[i] {
			mask[i] = cmp_f64(lv[i], rv[i], op)
		}
	}
	return mask
}

@[direct_array_access]
fn eval_f64_vs_lit(data []f64, c series.Series, val f64, op BinOp) []bool {
	n := data.len
	mut mask := []bool{len: n}
	if !c.has_nulls() {
		match op {
			.eq {
				for i in 0 .. n {
					mask[i] = data[i] == val
				}
			}
			.ne {
				for i in 0 .. n {
					mask[i] = data[i] != val
				}
			}
			.lt {
				for i in 0 .. n {
					mask[i] = data[i] < val
				}
			}
			.le {
				for i in 0 .. n {
					mask[i] = data[i] <= val
				}
			}
			.gt {
				for i in 0 .. n {
					mask[i] = data[i] > val
				}
			}
			.ge {
				for i in 0 .. n {
					mask[i] = data[i] >= val
				}
			}
			else {}
		}
		return mask
	}
	for i in 0 .. n {
		if c.is_valid(i) {
			mask[i] = cmp_f64(data[i], val, op)
		}
	}
	return mask
}

@[direct_array_access]
fn eval_i64_vs_lit(data []i64, c series.Series, val i64, op BinOp) []bool {
	n := data.len
	mut mask := []bool{len: n}
	if !c.has_nulls() {
		match op {
			.eq {
				for i in 0 .. n {
					mask[i] = data[i] == val
				}
			}
			.ne {
				for i in 0 .. n {
					mask[i] = data[i] != val
				}
			}
			.lt {
				for i in 0 .. n {
					mask[i] = data[i] < val
				}
			}
			.le {
				for i in 0 .. n {
					mask[i] = data[i] <= val
				}
			}
			.gt {
				for i in 0 .. n {
					mask[i] = data[i] > val
				}
			}
			.ge {
				for i in 0 .. n {
					mask[i] = data[i] >= val
				}
			}
			else {}
		}
		return mask
	}
	for i in 0 .. n {
		if c.is_valid(i) {
			mask[i] = cmp_i64(data[i], val, op)
		}
	}
	return mask
}

@[direct_array_access]
fn eval_col_vs_lit(c series.Series, op BinOp, lit Expr, swap bool) ![]bool {
	n := c.len()
	eff_op := if swap { flip_op(op) } else { op }
	match lit {
		LitF64 {
			if c.dtype == .f64 {
				return eval_f64_vs_lit(c.f64_data, c, lit.val, eff_op)
			}
			if c.dtype == .i64 {
				mut mask := []bool{len: n}
				idata := c.i64_data
				no_nulls := !c.has_nulls()
				for i in 0 .. n {
					if no_nulls || c.is_valid(i) {
						mask[i] = cmp_f64(f64(idata[i]), lit.val, eff_op)
					}
				}
				return mask
			}
			return error('lazy: cannot compare ${c.dtype} column `${c.name}` with f64 literal')
		}
		LitI64 {
			if c.dtype == .i64 {
				return eval_i64_vs_lit(c.i64_data, c, lit.val, eff_op)
			}
			if c.dtype == .f64 {
				return eval_f64_vs_lit(c.f64_data, c, f64(lit.val), eff_op)
			}
			return error('lazy: cannot compare ${c.dtype} column `${c.name}` with i64 literal')
		}
		LitStr {
			if c.dtype != .string {
				return error('lazy: cannot compare ${c.dtype} column `${c.name}` with string literal')
			}
			mut mask := []bool{len: n}
			sdata := c.str_data
			no_nulls := !c.has_nulls()
			for i in 0 .. n {
				if no_nulls || c.is_valid(i) {
					mask[i] = cmp_str(sdata[i], lit.val, eff_op)
				}
			}
			return mask
		}
		LitBool {
			if c.dtype != .bool {
				return error('lazy: cannot compare ${c.dtype} column `${c.name}` with bool literal')
			}
			if eff_op != .eq && eff_op != .ne {
				return error('lazy: ordering comparison `${eff_op}` unsupported for bool column `${c.name}`')
			}
			mut mask := []bool{len: n}
			bdata := c.bool_data
			no_nulls := !c.has_nulls()
			want_eq := eff_op == .eq
			for i in 0 .. n {
				if no_nulls || c.is_valid(i) {
					mask[i] = if want_eq { bdata[i] == lit.val } else { bdata[i] != lit.val }
				}
			}
			return mask
		}
		else {
			return error('lazy: expected scalar literal in comparison')
		}
	}
}

fn compare_series_cells(lc series.Series, li int, rc series.Series, ri int, op BinOp) !bool {
	if lc.dtype == .string || rc.dtype == .string {
		if lc.dtype != rc.dtype {
			return error('lazy: cannot compare ${lc.dtype} `${lc.name}` with ${rc.dtype} `${rc.name}`')
		}
		return cmp_str(lc.str_data[li], rc.str_data[ri], op)
	}
	if lc.dtype == .bool || rc.dtype == .bool {
		if lc.dtype != rc.dtype {
			return error('lazy: cannot compare ${lc.dtype} `${lc.name}` with ${rc.dtype} `${rc.name}`')
		}
		return match op {
			.eq { lc.bool_data[li] == rc.bool_data[ri] }
			.ne { lc.bool_data[li] != rc.bool_data[ri] }
			else { error('lazy: ordering comparison `${op}` unsupported for bool') }
		}
	}
	if lc.dtype == .i64 && rc.dtype == .i64 {
		return cmp_i64(lc.i64_data[li], rc.i64_data[ri], op)
	}
	lv := lc.get_numeric_f64(li)!
	rv := rc.get_numeric_f64(ri)!
	return cmp_f64(lv, rv, op)
}

fn flip_op(op BinOp) BinOp {
	return match op {
		.lt { BinOp.gt }
		.le { BinOp.ge }
		.gt { BinOp.lt }
		.ge { BinOp.le }
		else { op }
	}
}

@[inline]
fn cmp_f64(a f64, b f64, op BinOp) bool {
	return match op {
		.eq { a == b }
		.ne { a != b }
		.lt { a < b }
		.le { a <= b }
		.gt { a > b }
		.ge { a >= b }
		else { false }
	}
}

@[inline]
fn cmp_i64(a i64, b i64, op BinOp) bool {
	return match op {
		.eq { a == b }
		.ne { a != b }
		.lt { a < b }
		.le { a <= b }
		.gt { a > b }
		.ge { a >= b }
		else { false }
	}
}

@[inline]
fn cmp_str(a string, b string, op BinOp) bool {
	return match op {
		.eq { a == b }
		.ne { a != b }
		.lt { a < b }
		.le { a <= b }
		.gt { a > b }
		.ge { a >= b }
		else { false }
	}
}

fn format_expr_list(exprs []Expr) string {
	mut sb := strings.new_builder(64)
	sb.write_u8(`[`)
	for i, e in exprs {
		if i > 0 {
			sb.write_string(', ')
		}
		sb.write_string(e.str())
	}
	sb.write_u8(`]`)
	return sb.str()
}
