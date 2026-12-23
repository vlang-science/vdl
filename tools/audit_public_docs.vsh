#!/usr/bin/env -S v run

// Audit public V declarations for immediate `//` documentation comments.
import os

const public_kinds = ['fn', 'struct', 'interface', 'enum', 'type', 'const']
const default_excludes = ['examples/**', 'benchmarks/**', '**/*_test.v', '**/*.c.v']

struct MissingDoc {
	path        string
	line        int
	kind        string
	declaration string
}

struct CliArgs {
mut:
	root     string = '.'
	includes []string
	excludes []string
	summary  bool
	help     bool
}

fn print_usage() {
	println('Usage: audit_public_docs.vsh [--root DIR] [--include GLOB]... [--exclude GLOB]... [--summary]')
	println('')
	println('Audit public V declarations for immediate `//` documentation comments.')
	println('')
	println('Options:')
	println('  --root DIR       repository root (default: .)')
	println('  --include GLOB   glob of files to include; may be repeated')
	println('  --exclude GLOB   additional glob of files to exclude; may be repeated')
	println('  --summary        print only summary')
	println('  -h, --help       show this help message and exit')
}

fn parse_args(args []string) !CliArgs {
	mut parsed := CliArgs{}
	mut i := 0
	for i < args.len {
		arg := args[i]
		if arg == '-h' || arg == '--help' {
			parsed.help = true
			i++
		} else if arg == '--summary' {
			parsed.summary = true
			i++
		} else if arg == '--root' {
			if i + 1 >= args.len {
				return error('missing value for --root')
			}
			parsed.root = args[i + 1]
			i += 2
		} else if arg.starts_with('--root=') {
			parsed.root = arg.all_after('--root=')
			i++
		} else if arg == '--include' {
			if i + 1 >= args.len {
				return error('missing value for --include')
			}
			parsed.includes << args[i + 1]
			i += 2
		} else if arg.starts_with('--include=') {
			parsed.includes << arg.all_after('--include=')
			i++
		} else if arg == '--exclude' {
			if i + 1 >= args.len {
				return error('missing value for --exclude')
			}
			parsed.excludes << args[i + 1]
			i += 2
		} else if arg.starts_with('--exclude=') {
			parsed.excludes << arg.all_after('--exclude=')
			i++
		} else {
			return error('unrecognized argument: ${arg}')
		}
	}
	return parsed
}

fn git_files(root string) ![]string {
	git_exe := os.find_abs_path_of_executable('git') or {
		return error('git executable not found in PATH')
	}
	mut p := os.new_process(git_exe)
	p.set_args(['-C', root, 'ls-files', '*.v'])
	p.set_redirect_stdio()
	p.run()
	out := p.stdout_slurp()
	err_out := p.stderr_slurp()
	p.wait()
	code := p.code
	p.close()
	if code != 0 {
		return error('git ls-files failed (${code}): ${err_out.trim_space()}')
	}
	mut files := []string{}
	for raw in out.split('\n') {
		line := raw.trim_right('\r')
		if line.len > 0 {
			files << line
		}
	}
	return files
}

fn seg_match_at(pat string, pi int, s string, si int) bool {
	if pi == pat.len {
		return si == s.len
	}
	if pat[pi] == `*` {
		mut next_pi := pi + 1
		for next_pi < pat.len && pat[next_pi] == `*` {
			next_pi++
		}
		if next_pi == pat.len {
			return true
		}
		for k in si .. s.len + 1 {
			if seg_match_at(pat, next_pi, s, k) {
				return true
			}
		}
		return false
	}
	if si == s.len {
		return false
	}
	if pat[pi] == `?` || pat[pi] == s[si] {
		return seg_match_at(pat, pi + 1, s, si + 1)
	}
	return false
}

fn parts_match(pat_parts []string, pi int, path_parts []string, si int) bool {
	if pi == pat_parts.len {
		return si == path_parts.len
	}
	if pat_parts[pi] == '**' {
		mut next_pi := pi + 1
		for next_pi < pat_parts.len && pat_parts[next_pi] == '**' {
			next_pi++
		}
		if next_pi == pat_parts.len {
			return true
		}
		for k in si .. path_parts.len + 1 {
			if parts_match(pat_parts, next_pi, path_parts, k) {
				return true
			}
		}
		return false
	}
	if si == path_parts.len {
		return false
	}
	if seg_match_at(pat_parts[pi], 0, path_parts[si], 0) {
		return parts_match(pat_parts, pi + 1, path_parts, si + 1)
	}
	return false
}

fn path_match(pattern string, rel_path string) bool {
	normalized_pat := pattern.replace('\\', '/')
	normalized_rel := rel_path.replace('\\', '/')
	if normalized_pat.len == 0 {
		return false
	}
	anchored := normalized_pat.starts_with('/')
	pat_parts := normalized_pat.trim('/').split('/').filter(it.len > 0)
	path_parts := normalized_rel.trim('/').split('/').filter(it.len > 0)
	if pat_parts.len == 0 {
		return false
	}
	if anchored || pat_parts[0] == '**' {
		return parts_match(pat_parts, 0, path_parts, 0)
	}
	for start in 0 .. path_parts.len {
		if parts_match(pat_parts, 0, path_parts, start) {
			return true
		}
	}
	return false
}

fn is_excluded(path string, patterns []string) bool {
	for pattern in patterns {
		if path_match(pattern, path) {
			return true
		}
	}
	return false
}

fn declaration_kind(line string) ?string {
	stripped := line.trim_left(' \t\r')
	if !stripped.starts_with('pub ') {
		return none
	}
	rest := stripped[4..].trim_left(' \t\r')
	for kind in public_kinds {
		if rest == kind || rest.starts_with('${kind} ') {
			return kind
		}
	}
	return none
}

fn audit(root string, includes []string, excludes []string) ![]MissingDoc {
	mut missing := []MissingDoc{}
	files := git_files(root)!
	for rel in files {
		if includes.len > 0 {
			mut matched := false
			for pattern in includes {
				if path_match(pattern, rel) {
					matched = true
					break
				}
			}
			if !matched {
				continue
			}
		}
		if is_excluded(rel, excludes) {
			continue
		}
		content := os.read_file(os.join_path(root, rel)) or {
			return error('failed to read ${rel}: ${err}')
		}
		raw_lines := content.split('\n')
		mut lines := []string{cap: raw_lines.len}
		for l in raw_lines {
			lines << l.trim_right('\r')
		}
		for idx, line in lines {
			kind := declaration_kind(line) or { continue }
			mut prev_idx := idx - 1
			for prev_idx >= 0 && lines[prev_idx].trim_left(' \t\r').starts_with('@[') {
				prev_idx--
			}
			prev := if prev_idx >= 0 { lines[prev_idx].trim_left(' \t\r') } else { '' }
			if prev.starts_with('//') {
				continue
			}
			missing << MissingDoc{
				path:        rel
				line:        idx + 1
				kind:        kind
				declaration: line.trim_space()
			}
		}
	}
	return missing
}

fn main() {
	parsed := parse_args(os.args[1..]) or {
		eprintln('error: ${err}')
		exit(2)
	}
	if parsed.help {
		print_usage()
		exit(0)
	}
	root := os.real_path(parsed.root)
	mut excludes := []string{cap: default_excludes.len + parsed.excludes.len}
	excludes << default_excludes
	excludes << parsed.excludes

	missing := audit(root, parsed.includes, excludes) or {
		eprintln('error: ${err}')
		exit(1)
	}
	if parsed.summary {
		println('missing_public_docs=${missing.len}')
	} else {
		for item in missing {
			println('${item.path}:${item.line}: ${item.kind}: ${item.declaration}')
		}
		println('\nMissing public docs: ${missing.len}')
	}
	if missing.len > 0 {
		exit(1)
	}
}
