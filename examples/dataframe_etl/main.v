module main

import vdl.frame
import vdl.io.codecs as vdlio
import vdl.series

fn main() {
	csv_data := 'emp_id,dept,salary,active\n101,eng,140000.0,true\n102,eng,155000.0,true\n103,sales,,true\n104,sales,110000.0,false\n105,ops,95000.0,true\n'
	employees := vdlio.from_csv(csv_data) or { panic(err) }

	depts := frame.new([
		series.new_string('dept', ['eng', 'sales']),
		series.new_string('lead', ['Ada', 'Grace']),
	]) or { panic(err) }

	joined := employees.join(depts, 'dept', how: .left) or { panic(err) }
	summary := joined.group_by(['dept'], [
		frame.AggSpec{
			column: 'salary'
			op:     .count
			alias:  'valid_salaries'
		},
		frame.AggSpec{
			column: 'salary'
			op:     .mean
			alias:  'avg_salary'
		},
		frame.AggSpec{
			column: 'salary'
			op:     .max
			alias:  'max_salary'
		},
	]) or { panic(err) }

	println('=== Joined Employees ===')
	println(joined.pretty(10))
	println('=== Department Salary Summary ===')
	println(summary.pretty(10))

	jsonl := vdlio.to_jsonl(summary) or { panic(err) }
	println('=== Summary JSONL ===')
	print(jsonl)
}
