//! Hadoop 3.5.0 path globbing for `hdfs dfs`.
//!
//! Matches `FileSystem.globStatus`: brace expansion, then per-component
//! `*`, `?`, `[abc]` / `[^a]` / `[a-z]`, and `{a,b}` that stay inside one
//! path segment. A pattern with no wildcard returns the path itself when it
//! exists, and `NotFound` when it does not.

use hdfs_client::{file_stat, list_status, Entry, Names, Rpc};
use hdfs_proto::{HdfsError, INodeKind};

/// True when `pattern` contains a glob metacharacter.
#[must_use]
pub fn has_glob(pattern: &str) -> bool {
    let bytes = pattern.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' => i = i.saturating_add(2),
            b'*' | b'?' | b'[' | b'{' => return true,
            _ => i += 1,
        }
    }
    false
}

/// Expand Hadoop `{...,...}` groups that contain `/`, then glob each result.
pub fn glob_status<R: Rpc>(
    names: &mut Names<'_, R>,
    pattern: &str,
) -> Result<Vec<Entry>, HdfsError> {
    let flattened = expand_slash_braces(pattern).map_err(HdfsError::InvalidArgument)?;
    let mut saw_wildcard = false;
    let mut results = Vec::new();
    for flat in &flattened {
        if has_glob(flat) {
            saw_wildcard = true;
        }
        results.extend(glob_one(names, flat)?);
    }
    results.sort_by(|a, b| a.path.cmp(&b.path));
    results.dedup_by(|a, b| a.path == b.path);
    if results.is_empty() && !saw_wildcard && flattened.len() <= 1 {
        return Err(HdfsError::NotFound(pattern.to_string()));
    }
    Ok(results)
}

/// Expand every glob in `patterns`. Missing non-glob paths fail unless
/// `ignore_missing` is set (`-rm -f`).
pub fn expand_paths<R: Rpc>(
    names: &mut Names<'_, R>,
    patterns: &[String],
    ignore_missing: bool,
) -> Result<Vec<String>, HdfsError> {
    let mut out = Vec::new();
    for pattern in patterns {
        match glob_status(names, pattern) {
            Ok(entries) => {
                if entries.is_empty() && !ignore_missing {
                    return Err(HdfsError::NotFound(pattern.clone()));
                }
                for entry in entries {
                    out.push(entry.path);
                }
            }
            Err(HdfsError::NotFound(_)) if ignore_missing => {}
            Err(err) => return Err(err),
        }
    }
    Ok(out)
}

fn glob_one<R: Rpc>(names: &mut Names<'_, R>, pattern: &str) -> Result<Vec<Entry>, HdfsError> {
    if !has_glob(pattern) {
        return match file_stat(names, pattern) {
            Ok(entry) => Ok(vec![entry]),
            Err(HdfsError::NotFound(_)) => Ok(Vec::new()),
            Err(err) => Err(err),
        };
    }
    let absolute = pattern.starts_with('/');
    let components: Vec<&str> = pattern.split('/').filter(|part| !part.is_empty()).collect();
    let mut candidates = vec![GlobCandidate {
        path: if absolute {
            "/".to_string()
        } else {
            String::new()
        },
        directory: true,
    }];
    for (index, component) in components.iter().enumerate() {
        let last = index + 1 == components.len();
        let mut next = Vec::new();
        let patterned = component_has_glob(component);
        for candidate in candidates {
            if patterned {
                if !candidate.directory && !candidate.path.is_empty() {
                    continue;
                }
                let listing_path = listing_path(&candidate.path);
                let listing = match list_status(names, &listing_path) {
                    Ok(listing) => listing,
                    Err(HdfsError::NotFound(_)) => continue,
                    Err(err) => return Err(err),
                };
                if !listing.directory {
                    continue;
                }
                for child in listing.entries {
                    let name = basename(&child.path);
                    if !component_matches(component, name)? {
                        continue;
                    }
                    if !last && child.kind != INodeKind::Directory {
                        continue;
                    }
                    next.push(GlobCandidate {
                        path: child.path,
                        directory: child.kind == INodeKind::Directory,
                    });
                }
            } else {
                let child_path = join_component(&candidate.path, &unescape(component));
                match file_stat(names, &child_path) {
                    Ok(entry) => next.push(GlobCandidate {
                        path: entry.path,
                        directory: entry.kind == INodeKind::Directory,
                    }),
                    Err(HdfsError::NotFound(_)) => {}
                    Err(err) => return Err(err),
                }
            }
        }
        candidates = next;
        if candidates.is_empty() {
            break;
        }
    }
    let mut out = Vec::new();
    for candidate in candidates {
        let path = if candidate.path.is_empty() {
            ".".to_string()
        } else {
            candidate.path
        };
        match file_stat(names, &path) {
            Ok(entry) => out.push(entry),
            Err(HdfsError::NotFound(_)) => {}
            Err(err) => return Err(err),
        }
    }
    Ok(out)
}

struct GlobCandidate {
    path: String,
    directory: bool,
}

fn listing_path(path: &str) -> String {
    if path.is_empty() {
        ".".to_string()
    } else {
        path.to_string()
    }
}

fn join_component(parent: &str, name: &str) -> String {
    if parent.is_empty() {
        name.to_string()
    } else if parent == "/" {
        format!("/{name}")
    } else {
        format!("{parent}/{name}")
    }
}

fn basename(path: &str) -> &str {
    path.rsplit('/')
        .find(|part| !part.is_empty())
        .unwrap_or(path)
}

fn unescape(name: &str) -> String {
    let mut out = String::new();
    let mut chars = name.chars();
    while let Some(ch) = chars.next() {
        if ch == '\\' {
            if let Some(next) = chars.next() {
                out.push(next);
            }
        } else {
            out.push(ch);
        }
    }
    out
}

fn component_has_glob(component: &str) -> bool {
    has_glob(component)
}

/// Match one path component against a Hadoop glob, including `{a,b}`.
pub fn component_matches(pattern: &str, name: &str) -> Result<bool, HdfsError> {
    let alts = expand_segment_braces(pattern).map_err(HdfsError::InvalidArgument)?;
    for alt in alts {
        if glob_match(&alt, name).map_err(HdfsError::InvalidArgument)? {
            return Ok(true);
        }
    }
    Ok(false)
}

fn glob_match(pattern: &str, name: &str) -> Result<bool, String> {
    match_from(pattern.as_bytes(), 0, name.as_bytes(), 0)
}

fn match_from(pattern: &[u8], mut pi: usize, text: &[u8], mut ti: usize) -> Result<bool, String> {
    while pi < pattern.len() {
        match pattern[pi] {
            b'*' => {
                while pi < pattern.len() && pattern[pi] == b'*' {
                    pi += 1;
                }
                if pi == pattern.len() {
                    return Ok(true);
                }
                for skip in ti..=text.len() {
                    if match_from(pattern, pi, text, skip)? {
                        return Ok(true);
                    }
                }
                return Ok(false);
            }
            b'?' => {
                if ti >= text.len() {
                    return Ok(false);
                }
                pi += 1;
                ti += 1;
            }
            b'[' => {
                if ti >= text.len() {
                    return Ok(false);
                }
                let (ok, next) = match_class(pattern, pi, text[ti])?;
                if !ok {
                    return Ok(false);
                }
                pi = next;
                ti += 1;
            }
            b'\\' => {
                pi += 1;
                if pi >= pattern.len() {
                    return Err("Illegal file pattern: trailing backslash".into());
                }
                if ti >= text.len() || text[ti] != pattern[pi] {
                    return Ok(false);
                }
                pi += 1;
                ti += 1;
            }
            other => {
                if ti >= text.len() || text[ti] != other {
                    return Ok(false);
                }
                pi += 1;
                ti += 1;
            }
        }
    }
    Ok(ti == text.len())
}

fn match_class(pattern: &[u8], start: usize, value: u8) -> Result<(bool, usize), String> {
    let mut i = start + 1;
    if i >= pattern.len() {
        return Err("Illegal file pattern: unclosed character class".into());
    }
    let negate = matches!(pattern[i], b'^' | b'!');
    if negate {
        i += 1;
    }
    let mut matched = false;
    let mut first = true;
    while i < pattern.len() {
        if pattern[i] == b']' && !first {
            return Ok((matched != negate, i + 1));
        }
        first = false;
        let lo = pattern[i];
        if i + 2 < pattern.len() && pattern[i + 1] == b'-' && pattern[i + 2] != b']' {
            let hi = pattern[i + 2];
            if lo <= value && value <= hi {
                matched = true;
            }
            i += 3;
        } else {
            if lo == value {
                matched = true;
            }
            i += 1;
        }
    }
    Err("Illegal file pattern: unclosed character class".into())
}

fn expand_slash_braces(pattern: &str) -> Result<Vec<String>, String> {
    let mut pending = vec![pattern.to_string()];
    let mut done = Vec::new();
    while let Some(current) = pending.pop() {
        match expand_leftmost_slash_brace(&current)? {
            Some(expanded) => {
                for item in expanded.into_iter().rev() {
                    pending.push(item);
                }
            }
            None => done.push(current),
        }
    }
    Ok(done)
}

fn expand_leftmost_slash_brace(pattern: &str) -> Result<Option<Vec<String>>, String> {
    let bytes = pattern.as_bytes();
    let mut depth = 0i32;
    let mut start = None;
    let mut saw_slash = false;
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' => i += 1,
            b'{' => {
                if depth == 0 {
                    start = Some(i);
                    saw_slash = false;
                }
                depth += 1;
            }
            b'}' if depth > 0 => {
                depth -= 1;
                if depth == 0 {
                    if let Some(open) = start {
                        if saw_slash {
                            return split_brace(pattern, open, i).map(Some);
                        }
                    }
                    start = None;
                }
            }
            b'/' if depth > 0 => saw_slash = true,
            _ => {}
        }
        i += 1;
    }
    Ok(None)
}

fn split_brace(pattern: &str, open: usize, close: usize) -> Result<Vec<String>, String> {
    let prefix = &pattern[..open];
    let suffix = &pattern[close + 1..];
    let inner = &pattern[open + 1..close];
    let mut alts = Vec::new();
    let mut current = String::new();
    let mut depth = 0i32;
    let bytes = inner.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'\\' => {
                current.push('\\');
                if i + 1 < bytes.len() {
                    current.push(bytes[i + 1] as char);
                    i += 1;
                }
            }
            b'{' => {
                depth += 1;
                current.push('{');
            }
            b'}' => {
                depth -= 1;
                current.push('}');
            }
            b',' if depth == 0 => {
                alts.push(current);
                current = String::new();
            }
            other => current.push(other as char),
        }
        i += 1;
    }
    alts.push(current);
    Ok(alts
        .into_iter()
        .map(|alt| format!("{prefix}{alt}{suffix}"))
        .collect())
}

fn expand_segment_braces(pattern: &str) -> Result<Vec<String>, String> {
    let Some(open) = pattern.find('{') else {
        return Ok(vec![pattern.to_string()]);
    };
    let mut depth = 0i32;
    let bytes = pattern.as_bytes();
    let mut close = None;
    for (i, byte) in bytes.iter().enumerate().skip(open) {
        match byte {
            b'{' => depth += 1,
            b'}' => {
                depth -= 1;
                if depth == 0 {
                    close = Some(i);
                    break;
                }
            }
            _ => {}
        }
    }
    let Some(close) = close else {
        return Err("Illegal file pattern: unclosed group".into());
    };
    let expanded = split_brace(pattern, open, close)?;
    let mut out = Vec::new();
    for item in expanded {
        out.extend(expand_segment_braces(&item)?);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn star_question_and_class_match_hadoop_globs() {
        assert!(component_matches("*", "file").unwrap());
        assert!(component_matches("*.txt", "a.txt").unwrap());
        assert!(!component_matches("*.txt", "a.csv").unwrap());
        assert!(component_matches("file?", "file1").unwrap());
        assert!(!component_matches("file?", "file").unwrap());
        assert!(component_matches("file[0-9]", "file7").unwrap());
        assert!(!component_matches("file[0-9]", "filea").unwrap());
        assert!(component_matches("file[^0-9]", "filea").unwrap());
        assert!(!component_matches("file[^0-9]", "file7").unwrap());
        assert!(component_matches("{foo,bar}.txt", "foo.txt").unwrap());
        assert!(component_matches("{foo,bar}.txt", "bar.txt").unwrap());
        assert!(!component_matches("{foo,bar}.txt", "baz.txt").unwrap());
    }

    #[test]
    fn slash_braces_flatten_before_component_matching() {
        let expanded = expand_slash_braces("/data/{a/b,c}").unwrap();
        assert_eq!(
            expanded,
            vec!["/data/a/b".to_string(), "/data/c".to_string()]
        );
        assert!(!has_glob("/plain/path"));
        assert!(has_glob("/data/*.txt"));
        assert!(has_glob("/data/file[0-9]"));
        assert!(has_glob("/data/{a,b}"));
    }
}
