module lazy

import strings
import vdl.frame

// ScanPlan represents the leaf scan over an in-memory `frame.DataFrame` with
// optional pruned column projection and pushed-down filter predicates.
pub struct ScanPlan {
pub:
	source         frame.DataFrame
	projected_cols []string
	pushed_filters []Expr
}

// PlanBox heap-allocates a child `LogicalPlan` node safely for recursive query trees.
@[heap]
pub struct PlanBox {
pub:
	plan LogicalPlan
}

// FilterPlan filters rows matching `predicate` over `input`.
pub struct FilterPlan {
pub:
	input     &PlanBox
	predicate Expr
}

// ProjectPlan selects an ordered subset of `columns` from `input`.
pub struct ProjectPlan {
pub:
	input   &PlanBox
	columns []string
}

// AggregatePlan groups `input` by `keys` and computes `aggs`.
pub struct AggregatePlan {
pub:
	input &PlanBox
	keys  []string
	aggs  []frame.AggSpec
}

// LimitPlan caps the output to at most `n` rows.
pub struct LimitPlan {
pub:
	input &PlanBox
	n     int
}

// NamedExpr binds an output column name to the expression producing it.
pub struct NamedExpr {
pub:
	name string
	expr Expr
}

// WithColumnsPlan adds or replaces columns computed by `exprs` over `input`.
// Expressions evaluate sequentially: later ones may reference columns
// produced by earlier ones in the same node.
pub struct WithColumnsPlan {
pub:
	input &PlanBox
	exprs []NamedExpr
}

// LogicalPlan represents a relational query plan tree (`Scan -> Filter -> Project -> Aggregate -> Limit`, with `WithColumns` derivations).
pub type LogicalPlan = ScanPlan
	| FilterPlan
	| ProjectPlan
	| AggregatePlan
	| LimitPlan
	| WithColumnsPlan

// LazyFrame builds and optimizes a lazy query over a `frame.DataFrame`.
pub struct LazyFrame {
pub:
	plan LogicalPlan
}

// scan starts a `LazyFrame` query over `df`.
pub fn scan(df frame.DataFrame) LazyFrame {
	return LazyFrame{
		plan: ScanPlan{
			source:         df
			projected_cols: []string{}
			pushed_filters: []Expr{}
		}
	}
}

// filter appends a `FilterPlan` node to the lazy query.
pub fn (lf LazyFrame) filter(predicate Expr) LazyFrame {
	return LazyFrame{
		plan: FilterPlan{
			input:     &PlanBox{ plan: lf.plan }
			predicate: predicate
		}
	}
}

// select appends a `ProjectPlan` node to the lazy query.
pub fn (lf LazyFrame) select(columns []string) LazyFrame {
	return LazyFrame{
		plan: ProjectPlan{
			input:   &PlanBox{ plan: lf.plan }
			columns: columns.clone()
		}
	}
}

// group_by_agg appends an `AggregatePlan` node (`group_by` + `aggs`) to the lazy query.
pub fn (lf LazyFrame) group_by_agg(keys []string, aggs []frame.AggSpec) LazyFrame {
	return LazyFrame{
		plan: AggregatePlan{
			input: &PlanBox{ plan: lf.plan }
			keys:  keys.clone()
			aggs:  aggs.clone()
		}
	}
}

// with_columns appends a `WithColumnsPlan` node deriving new columns (or
// replacing existing ones) from numeric expressions.
pub fn (lf LazyFrame) with_columns(exprs []NamedExpr) LazyFrame {
	return LazyFrame{
		plan: WithColumnsPlan{
			input: &PlanBox{ plan: lf.plan }
			exprs: exprs.clone()
		}
	}
}

// limit appends a `LimitPlan` node capping output to `n` rows.
pub fn (lf LazyFrame) limit(n int) LazyFrame {
	return LazyFrame{
		plan: LimitPlan{
			input: &PlanBox{ plan: lf.plan }
			n:     n
		}
	}
}

// optimize applies predicate pushdown and projection pruning to `lf.plan`.
pub fn (lf LazyFrame) optimize() LogicalPlan {
	return optimize_plan(lf.plan)
}

// optimize_plan runs predicate pushdown followed by projection pruning on `plan`.
pub fn optimize_plan(plan LogicalPlan) LogicalPlan {
	pushed := push_predicates(plan, []Expr{})
	return prune_projections(pushed, []string{})
}

fn push_predicates(plan LogicalPlan, pending []Expr) LogicalPlan {
	match plan {
		ScanPlan {
			mut filters := plan.pushed_filters.clone()
			filters << pending
			return ScanPlan{
				source:         plan.source
				projected_cols: plan.projected_cols.clone()
				pushed_filters: filters
			}
		}
		FilterPlan {
			mut combined := pending.clone()
			combined << split_conjunctions(plan.predicate)
			return push_predicates(plan.input.plan, combined)
		}
		ProjectPlan {
			mut allowed := map[string]bool{}
			for c in plan.columns {
				allowed[c] = true
			}
			mut pushable := []Expr{}
			mut keep_above := []Expr{}
			for p in pending {
				if all_cols_in_set(p.referenced_columns(), allowed) {
					pushable << p
				} else {
					keep_above << p
				}
			}
			inner := push_predicates(plan.input.plan, pushable)
			mut res := LogicalPlan(ProjectPlan{
				input:   &PlanBox{ plan: inner }
				columns: plan.columns.clone()
			})
			if combined_above := combine_conjunctions(keep_above) {
				res = FilterPlan{
					input:     &PlanBox{ plan: res }
					predicate: combined_above
				}
			}
			return res
		}
		AggregatePlan {
			// Only predicates referencing exclusively group-by keys can be pushed below Aggregate.
			mut key_set := map[string]bool{}
			for k in plan.keys {
				key_set[k] = true
			}
			mut pushable := []Expr{}
			mut keep_above := []Expr{}
			for p in pending {
				if all_cols_in_set(p.referenced_columns(), key_set) {
					pushable << p
				} else {
					keep_above << p
				}
			}
			inner := push_predicates(plan.input.plan, pushable)
			mut res := LogicalPlan(AggregatePlan{
				input: &PlanBox{ plan: inner }
				keys:  plan.keys.clone()
				aggs:  plan.aggs.clone()
			})
			if combined_above := combine_conjunctions(keep_above) {
				res = FilterPlan{
					input:     &PlanBox{ plan: res }
					predicate: combined_above
				}
			}
			return res
		}
		LimitPlan {
			// Filters above Limit MUST NOT be pushed below Limit.
			inner := push_predicates(plan.input.plan, []Expr{})
			mut res := LogicalPlan(LimitPlan{
				input: &PlanBox{ plan: inner }
				n:     plan.n
			})
			if combined_above := combine_conjunctions(pending) {
				res = FilterPlan{
					input:     &PlanBox{ plan: res }
					predicate: combined_above
				}
			}
			return res
		}
		WithColumnsPlan {
			// Predicates referencing a produced column must stay above
			// this node; the rest may be pushed below it.
			mut produced := map[string]bool{}
			for ne in plan.exprs {
				produced[ne.name] = true
			}
			mut pushable := []Expr{}
			mut keep_above := []Expr{}
			for p in pending {
				mut uses_produced := false
				for c in p.referenced_columns() {
					if c in produced {
						uses_produced = true
					}
				}
				if uses_produced {
					keep_above << p
				} else {
					pushable << p
				}
			}
			inner := push_predicates(plan.input.plan, pushable)
			mut res := LogicalPlan(WithColumnsPlan{
				input: &PlanBox{ plan: inner }
				exprs: plan.exprs.clone()
			})
			if combined_above := combine_conjunctions(keep_above) {
				res = FilterPlan{
					input:     &PlanBox{ plan: res }
					predicate: combined_above
				}
			}
			return res
		}
	}
}

fn prune_projections(plan LogicalPlan, required []string) LogicalPlan {
	match plan {
		ScanPlan {
			if required.len == 0 && plan.projected_cols.len == 0 {
				return plan
			}
			mut need_set := map[string]bool{}
			for r in required {
				need_set[r] = true
			}
			for f in plan.pushed_filters {
				for c in f.referenced_columns() {
					need_set[c] = true
				}
			}
			// Preserve source column order for pruned Scan.
			mut pruned := []string{}
			for col_name in plan.source.column_names() {
				if col_name in need_set {
					pruned << col_name
				}
			}
			if pruned.len == 0 && required.len > 0 {
				pruned = required.clone()
			}
			return ScanPlan{
				source:         plan.source
				projected_cols: pruned
				pushed_filters: plan.pushed_filters.clone()
			}
		}
		FilterPlan {
			mut child_req := required.clone()
			if child_req.len > 0 {
				for c in plan.predicate.referenced_columns() {
					if c !in child_req {
						child_req << c
					}
				}
			}
			inner := prune_projections(plan.input.plan, child_req)
			return FilterPlan{
				input:     &PlanBox{ plan: inner }
				predicate: plan.predicate
			}
		}
		ProjectPlan {
			eff := if required.len > 0 {
				intersect_ordered(plan.columns, required)
			} else {
				plan.columns.clone()
			}
			inner := prune_projections(plan.input.plan, eff)
			// Elide redundant Project if direct child Scan already yields exact columns.
			if inner is ScanPlan {
				if inner.projected_cols == eff {
					return inner
				}
			}
			return ProjectPlan{
				input:   &PlanBox{ plan: inner }
				columns: eff
			}
		}
		AggregatePlan {
			mut child_req := plan.keys.clone()
			for a in plan.aggs {
				if a.column !in child_req {
					child_req << a.column
				}
			}
			inner := prune_projections(plan.input.plan, child_req)
			return AggregatePlan{
				input: &PlanBox{ plan: inner }
				keys:  plan.keys.clone()
				aggs:  plan.aggs.clone()
			}
		}
		LimitPlan {
			inner := prune_projections(plan.input.plan, required)
			return LimitPlan{
				input: &PlanBox{ plan: inner }
				n:     plan.n
			}
		}
		WithColumnsPlan {
			if required.len == 0 {
				inner := prune_projections(plan.input.plan, required)
				return WithColumnsPlan{
					input: &PlanBox{ plan: inner }
					exprs: plan.exprs.clone()
				}
			}
			// Keep only the expressions needed downstream, closing over
			// produced-column dependencies between them.
			mut produced := map[string]int{}
			for i, ne in plan.exprs {
				produced[ne.name] = i
			}
			mut keep := []bool{len: plan.exprs.len}
			mut child_req := []string{}
			for r in required {
				if r in produced {
					keep[produced[r]] = true
				} else if r !in child_req {
					child_req << r
				}
			}
			mut changed := true
			for changed {
				changed = false
				for i, ne in plan.exprs {
					if !keep[i] {
						continue
					}
					for c in ne.expr.referenced_columns() {
						if c in produced {
							if !keep[produced[c]] {
								keep[produced[c]] = true
								changed = true
							}
						} else if c !in child_req {
							child_req << c
						}
					}
				}
			}
			mut kept_exprs := []NamedExpr{}
			for i, ne in plan.exprs {
				if keep[i] {
					kept_exprs << ne
				}
			}
			inner := prune_projections(plan.input.plan, child_req)
			return WithColumnsPlan{
				input: &PlanBox{ plan: inner }
				exprs: kept_exprs
			}
		}
	}
}

// explain returns a human-readable tree of the optimized logical plan.
pub fn (lf LazyFrame) explain() string {
	return explain_plan(lf.optimize())
}

// explain_unoptimized returns the unoptimized logical plan tree.
pub fn (lf LazyFrame) explain_unoptimized() string {
	return explain_plan(lf.plan)
}

// explain_plan formats any `LogicalPlan` as an indented bottom-up/top-down operator tree.
pub fn explain_plan(plan LogicalPlan) string {
	mut sb := strings.new_builder(256)
	format_plan_node(plan, 0, mut sb)
	return sb.str()
}

fn format_plan_node(plan LogicalPlan, depth int, mut sb strings.Builder) {
	indent := '  '.repeat(depth)
	match plan {
		ScanPlan {
			cols_str := if plan.projected_cols.len == 0 {
				'*'
			} else {
				plan.projected_cols.join(', ')
			}
			filters_str := if plan.pushed_filters.len == 0 {
				'none'
			} else {
				format_expr_list(plan.pushed_filters)
			}
			sb.write_string('${indent}Scan(rows=${plan.source.height()}, cols=[${cols_str}], filters=${filters_str})\n')
		}
		FilterPlan {
			sb.write_string('${indent}Filter(${plan.predicate.str()})\n')
			format_plan_node(plan.input.plan, depth + 1, mut sb)
		}
		ProjectPlan {
			sb.write_string('${indent}Project([${plan.columns.join(', ')}])\n')
			format_plan_node(plan.input.plan, depth + 1, mut sb)
		}
		AggregatePlan {
			mut agg_strs := []string{cap: plan.aggs.len}
			for a in plan.aggs {
				agg_strs << '${a.op}(${a.column}) AS ${a.output_name()}'
			}
			sb.write_string('${indent}Aggregate(keys=[${plan.keys.join(', ')}], aggs=[${agg_strs.join(', ')}])\n')
			format_plan_node(plan.input.plan, depth + 1, mut sb)
		}
		LimitPlan {
			sb.write_string('${indent}Limit(${plan.n})\n')
			format_plan_node(plan.input.plan, depth + 1, mut sb)
		}
		WithColumnsPlan {
			mut parts := []string{cap: plan.exprs.len}
			for ne in plan.exprs {
				parts << '${ne.name} = ${ne.expr.str()}'
			}
			sb.write_string('${indent}WithColumns([${parts.join(', ')}])\n')
			format_plan_node(plan.input.plan, depth + 1, mut sb)
		}
	}
}

// collect optimizes and executes the `LazyFrame`, returning the materialized `frame.DataFrame`.
pub fn (lf LazyFrame) collect() !frame.DataFrame {
	opt := lf.optimize()
	return execute_plan(opt)
}

fn execute_plan(plan LogicalPlan) !frame.DataFrame {
	match plan {
		ScanPlan {
			mut df := if plan.projected_cols.len > 0 {
				plan.source.select(plan.projected_cols)!
			} else {
				plan.source
			}
			if plan.pushed_filters.len > 0 {
				if combined := combine_conjunctions(plan.pushed_filters) {
					mask := combined.eval_mask(df)!
					df = df.filter_mask(mask)!
				}
			}
			return df
		}
		FilterPlan {
			df := execute_plan(plan.input.plan)!
			mask := plan.predicate.eval_mask(df)!
			return df.filter_mask(mask)
		}
		ProjectPlan {
			df := execute_plan(plan.input.plan)!
			return df.select(plan.columns)
		}
		AggregatePlan {
			df := execute_plan(plan.input.plan)!
			return df.group_by(plan.keys, plan.aggs)
		}
		LimitPlan {
			df := execute_plan(plan.input.plan)!
			return df.head(plan.n)
		}
		WithColumnsPlan {
			mut df := execute_plan(plan.input.plan)!
			for ne in plan.exprs {
				if ne.name.trim_space().len == 0 {
					return error('lazy.with_columns: column name must not be empty')
				}
				computed := ne.expr.eval(df)!
				df = df.with_column(computed.with_name(ne.name))!
			}
			return df
		}
	}
}

fn all_cols_in_set(cols []string, allowed map[string]bool) bool {
	for c in cols {
		if c !in allowed {
			return false
		}
	}
	return true
}

fn intersect_ordered(base []string, required []string) []string {
	mut req := map[string]bool{}
	for r in required {
		req[r] = true
	}
	mut out := []string{}
	for b in base {
		if b in req {
			out << b
		}
	}
	return if out.len > 0 { out } else { base.clone() }
}
