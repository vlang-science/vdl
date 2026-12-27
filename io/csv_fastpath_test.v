module io

import encoding.csv
import strconv

const fast_path_corpus = [
	'a,b\n1,2\n',
	'a,b\n1,2',
	'a,b\r\n1,2\r\n',
	'a,b\r\n\r\n1,2\r\n',
	'a,b\n\n1,2\n\n',
	'a,b,\n1,2,\n',
	',\n,\n',
	'a\n1\n2\n',
	'a,b\n1,2,3\n',
	'a,b\n1\n',
	'a,b\n 1 , 2 \n',
	'a,b\n1,2\n#not-a-comment\n',
	'a,"b,c"\n1,2\n',
	'a,b\r1,2\r',
	'a,b\r\n1,2\r3,4\n',
	'\n\n',
	'a,b\n\n',
	'one\n',
	'one',
]

fn assert_scanner_matches_vlib(input string, delimiter u8) {
	mut reader := csv.new_reader(input, delimiter: delimiter, comment: `#`)
	mut scanner := new_fast_csv_scanner(input, delimiter)
	mut rec := []string{}
	for {
		want := reader.read() or { break }
		assert scanner.next_into(mut rec), 'fast scanner ended early on `${input}`'
		assert rec == want, 'input `${input}`: got ${rec}, want ${want}'
	}
	assert !scanner.next_into(mut rec), 'fast scanner produced extra records for `${input}`'
}

fn test_fast_csv_scanner_matches_vlib_reader() {
	for input in fast_path_corpus {
		if can_scan_csv_fast(input, `,`, `#`) {
			assert_scanner_matches_vlib(input, `,`)
		}
	}
	// Other common delimiters over a mixed-endings corpus.
	mixed := [
		['a;b\n1;2\n', ';'],
		['a;b\r\n1;2\r\n', ';'],
		[';\n;\n', ';'],
		['a;b\n\n1;2', ';'],
		['a\tb\n1\t2\n', '\t'],
		['a\tb\r\n1\t2\r\n', '\t'],
		['\t\n\t\n', '\t'],
		['a|b\n1|2\n', '|'],
		['|\n|\n', '|'],
	]
	for pair in mixed {
		input := pair[0]
		delimiter := pair[1][0]
		if can_scan_csv_fast(input, delimiter, `#`) {
			assert_scanner_matches_vlib(input, delimiter)
		}
	}
}

fn test_fast_csv_scanner_matches_vlib_reader_on_random_input() {
	// Deterministic fuzz-lite: random strings over the bytes that matter for
	// the scanner (fields, delimiter, CR/LF, spaces) must produce exactly the
	// vlib reader's records whenever the fast path qualifies.
	alphabet := ['a', 'b', ',', '\n', '\r', ' ']
	mut rng := u64(0x2545f4914f6cdd1d)
	for _ in 0 .. 300 {
		rng ^= rng << 13
		rng ^= rng >> 7
		rng ^= rng << 17
		length := int(rng % 40)
		mut input := ''
		for _ in 0 .. length {
			rng ^= rng << 13
			rng ^= rng >> 7
			rng ^= rng << 17
			input += alphabet[int(rng % u64(alphabet.len))]
		}
		if can_scan_csv_fast(input, `,`, `#`) {
			assert_scanner_matches_vlib(input, `,`)
		}
	}
}

fn test_fast_csv_path_requires_plain_input() {
	assert can_scan_csv_fast('a,b\n1,2\n', `,`, `#`)
	assert can_scan_csv_fast('a;b\r\n1;2\r\n', `;`, `#`)
	assert !can_scan_csv_fast('a,"b"\n', `,`, `#`)
	assert !can_scan_csv_fast('a,b\n#x\n', `,`, `#`)
	assert !can_scan_csv_fast('a,b\r1,2', `,`, `#`)
	assert !can_scan_csv_fast('a,b\n', `\n`, `#`)
	assert !can_scan_csv_fast('a,b\n', `,`, `,`)
}

fn test_fast_decimal_parsers_match_strconv() {
	// Whenever the fast path accepts a literal it must agree bit-for-bit with
	// the reference parser; the fallback covers everything it rejects.
	floats := ['0', '-0.0', '1', '-1', '1.5', '-2.25', '123456789.123456789', '1e10', '1.5e-3',
		'nan', 'inf', '9007199254740993', '0.00000000000000000000001', '123456789012345678901234567890',
		'.5', '1.', '+3.5', 'abc', '']
	for s in floats {
		if v := parse_f64_fast(s) {
			assert v == strconv.atof64(s)!, 'fast f64 differs for `${s}`'
		}
	}
	ints := ['0', '-1', '42', '+7', '9223372036854775807', '-9223372036854775808',
		'999999999999999999999', 'x', '', '-']
	for s in ints {
		if v := parse_i64_fast(s) {
			assert v == strconv.parse_int(s, 10, 64)!, 'fast i64 differs for `${s}`'
		}
	}
}

fn test_fast_csv_direct_demotions_nulls_and_edge_cases() {
	// 1. Demotions: bool->string (preserving original casing), i64->f64 (including >2^53),
	//    i64->string (preserving untrimmed text), f64->string, leading nulls, all-null col.
	csv_demote := 'b2s,i2f,i2s,f2s,lead_null,all_null\n' +
		'TRUE,9007199254740993, 10 ,1.50,NA,null\n' +
		'False,42,20,2.25,NULL,\n' +
		'maybe,3.5,oops,bad,99,NA\n'
	df := from_csv(csv_demote)!
	assert df.height() == 3
	assert df.column('b2s')!.dtype == .string
	assert df.column('b2s')!.get_string(0)! == 'TRUE'
	assert df.column('b2s')!.get_string(1)! == 'False'
	assert df.column('b2s')!.get_string(2)! == 'maybe'

	assert df.column('i2f')!.dtype == .f64
	assert df.column('i2f')!.get_f64(0)! == strconv.atof64('9007199254740993')!
	assert df.column('i2f')!.get_f64(1)! == 42.0
	assert df.column('i2f')!.get_f64(2)! == 3.5

	assert df.column('i2s')!.dtype == .string
	assert df.column('i2s')!.get_string(0)! == ' 10 '
	assert df.column('i2s')!.get_string(2)! == 'oops'

	assert df.column('f2s')!.dtype == .string
	assert df.column('f2s')!.get_string(0)! == '1.50'
	assert df.column('f2s')!.get_string(2)! == 'bad'

	assert df.column('lead_null')!.dtype == .i64
	assert df.column('lead_null')!.is_null(0)
	assert df.column('lead_null')!.is_null(1)
	assert df.column('lead_null')!.get_i64(2)! == 99

	assert df.column('all_null')!.dtype == .string
	assert df.column('all_null')!.null_count() == 3

	// 2. Late nulls across byte boundaries (> 8 rows before first null).
	mut lines := ['k,v']
	for i in 0 .. 20 {
		if i == 11 || i == 19 {
			lines << 'key_${i},NA'
		} else {
			lines << 'key_${i},${i}'
		}
	}
	df_late := from_csv(lines.join('\n') + '\n')!
	assert df_late.height() == 20
	vcol := df_late.column('v')!
	assert vcol.dtype == .i64 && vcol.null_count() == 2
	assert vcol.is_valid(10) && vcol.get_i64(10)! == 10
	assert vcol.is_null(11) && vcol.is_valid(12) && vcol.get_i64(12)! == 12 && vcol.is_null(19)

	// 3. Header-only CSV, CRLF, short/wide rows, infer_types=false, custom null_tokens.
	hdr_only := from_csv('a,b\n')!
	assert hdr_only.height() == 0 && hdr_only.width() == 2

	ragged := from_csv('a,b\r\n1,\r\n2,3,4\r\n5\r\n')!
	assert ragged.height() == 3
	assert ragged.column('a')!.get_i64(0)! == 1 && ragged.column('b')!.is_null(0)
	assert ragged.column('a')!.get_i64(1)! == 2 && ragged.column('b')!.get_i64(1)! == 3
	assert ragged.column('a')!.get_i64(2)! == 5 && ragged.column('b')!.is_null(2)

	no_infer := from_csv('x,y\n1,true\n2,false\n', infer_types: false)!
	assert no_infer.column('x')!.dtype == .string && no_infer.column('y')!.dtype == .string

	custom_null_i := from_csv('x\n1\nMISSING\n', null_tokens: ['MISSING'])!
	assert custom_null_i.column('x')!.dtype == .i64
	assert custom_null_i.column('x')!.get_i64(0)! == 1 && custom_null_i.column('x')!.is_null(1)

	custom_null_s := from_csv('x,y\n1,a\nMISSING,b\n,c\n', null_tokens: ['MISSING'])!
	assert custom_null_s.column('x')!.dtype == .string
	assert !custom_null_s.column('x')!.is_null(0) && custom_null_s.column('x')!.is_null(1)
	assert !custom_null_s.column('x')!.is_null(2) && custom_null_s.column('x')!.get_string(2)! == ''

	// 4. High-cardinality strings (> 256 unique values exercising string cache collisions).
	mut hc_lines := ['id,tag']
	for i in 0 .. 400 {
		hc_lines << '${i},unique_tag_${i}'
	}
	df_hc := from_csv(hc_lines.join('\n') + '\n')!
	assert df_hc.height() == 400
	tcol := df_hc.column('tag')!
	assert tcol.get_string(0)! == 'unique_tag_0'
	assert tcol.get_string(399)! == 'unique_tag_399'
}
