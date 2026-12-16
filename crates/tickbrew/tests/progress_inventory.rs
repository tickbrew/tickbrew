//! Format check for `docs/progress/features.csv`.
//!
//! Validates only the shape of the file (columns, statuses, unique and sorted rows, existing
//! `source` paths, `missing` rows without a source). It never counts rows per status and never
//! derives percentages.

use std::path::{Component, Path, PathBuf};

const STATUSES: [&str; 4] = ["verified", "unverified", "incomplete", "missing"];

/// Returns every format violation of `text`, each prefixed with its 1-based line number.
fn validate(text: &str, root: &Path) -> Vec<String> {
    let mut errors = Vec::new();
    let Some(body) = text.strip_suffix('\n') else {
        let lines = text.split('\n').count();
        return vec![format!("line {lines}: file must end with a newline")];
    };
    let mut previous: Option<(&str, &str, &str)> = None;
    for (index, line) in body.split('\n').enumerate() {
        let n = index + 1;
        if line.is_empty() {
            errors.push(format!("line {n}: blank line"));
            continue;
        }
        if line.contains('\r') {
            errors.push(format!("line {n}: contains a carriage return"));
            continue;
        }
        if n == 1 {
            if line != HEADER {
                errors.push(format!("line 1: header must be exactly \"{HEADER}\""));
            }
            continue;
        }
        let fields: Vec<&str> = line.split(',').collect();
        if fields.len() != 7 {
            errors.push(format!(
                "line {n}: expected 7 fields, found {}",
                fields.len()
            ));
            continue;
        }
        if line.contains('"') {
            errors.push(format!("line {n}: field contains a double quote"));
            continue;
        }
        let [area, group, feature, status, _spec, source, _issues] = fields[..] else {
            unreachable!("field count checked above");
        };
        for (name, value) in [("area", area), ("group", group), ("feature", feature)] {
            if value.is_empty() {
                errors.push(format!("line {n}: empty {name}"));
            }
        }
        if !STATUSES.contains(&status) {
            errors.push(format!("line {n}: unknown status \"{status}\""));
        }
        let key = (area, group, feature);
        if let Some(prev) = previous {
            if key == prev {
                errors.push(format!("line {n}: duplicate row {area},{group},{feature}"));
            } else if key < prev {
                errors.push(format!(
                    "line {n}: row out of order ({area},{group},{feature} after {},{},{})",
                    prev.0, prev.1, prev.2
                ));
            }
        }
        previous = Some(key);
        if status == "missing" && !source.is_empty() {
            errors.push(format!("line {n}: a missing row must have an empty source"));
        }
        if !source.is_empty() {
            for path in source.split(';') {
                if path.is_empty() {
                    errors.push(format!("line {n}: empty source path"));
                } else if path.contains('\\')
                    || Path::new(path).components().any(|c| {
                        matches!(
                            c,
                            Component::Prefix(_)
                                | Component::RootDir
                                | Component::ParentDir
                                | Component::CurDir
                        )
                    })
                {
                    errors.push(format!(
                        "line {n}: source path must be repository-relative: {path}"
                    ));
                } else if !root.join(path).exists() {
                    errors.push(format!("line {n}: source path does not exist: {path}"));
                }
            }
        }
    }
    errors
}

const HEADER: &str = "area,group,feature,status,spec,source,issues";

fn root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn check(body: &str) -> Vec<String> {
    validate(&format!("{HEADER}\n{body}"), &root())
}

#[test]
fn real_inventory_has_a_valid_format() {
    let path = root().join("docs/progress/features.csv");
    let text = std::fs::read_to_string(&path).expect("features.csv must exist and be UTF-8");
    let violations = validate(&text, &root());
    assert!(
        violations.is_empty(),
        "features.csv format violations:\n{}",
        violations.join("\n")
    );
}

#[test]
fn valid_sample_has_no_violation() {
    let body = "a,g,one,verified,S1,Cargo.toml;crates,\na,g,two,missing,,,\nb,g,one,unverified,,Cargo.toml,#1\n";
    assert_eq!(check(body), Vec::<String>::new());
    assert_eq!(check(""), Vec::<String>::new());
}

#[test]
fn rule1_header_must_match_exactly() {
    let v = validate("area,group,feature,state,spec,source,issues\n", &root());
    assert_eq!(
        v,
        vec!["line 1: header must be exactly \"area,group,feature,status,spec,source,issues\""]
    );
}

#[test]
fn rule2_field_count_and_quotes() {
    assert_eq!(
        check("a,g,f,missing,,\n"),
        vec!["line 2: expected 7 fields, found 6"]
    );
    assert_eq!(
        check("a,g,f,missing,,,,\n"),
        vec!["line 2: expected 7 fields, found 8"]
    );
    assert_eq!(
        check("a,g,\"f\",missing,,,\n"),
        vec!["line 2: field contains a double quote"]
    );
}

#[test]
fn rule3_area_group_feature_not_empty() {
    assert_eq!(check(",g,f,missing,,,\n"), vec!["line 2: empty area"]);
    assert_eq!(check("a,,f,missing,,,\n"), vec!["line 2: empty group"]);
    assert_eq!(check("a,g,,missing,,,\n"), vec!["line 2: empty feature"]);
}

#[test]
fn rule4_status_must_be_known() {
    assert_eq!(
        check("a,g,f,done,,,\n"),
        vec!["line 2: unknown status \"done\""]
    );
    assert_eq!(check("a,g,f,incomplete,,,\n"), Vec::<String>::new());
}

#[test]
fn rule5_rows_unique_and_sorted() {
    assert_eq!(
        check("a,g,f,missing,,,\na,g,f,unverified,,,\n"),
        vec!["line 3: duplicate row a,g,f"]
    );
    assert_eq!(
        check("a,g,b,missing,,,\na,g,a,missing,,,\n"),
        vec!["line 3: row out of order (a,g,a after a,g,b)"]
    );
    assert_eq!(
        check("b,g,a,missing,,,\na,g,a,missing,,,\n"),
        vec!["line 3: row out of order (a,g,a after b,g,a)"]
    );
}

#[test]
fn rule6_source_paths_must_exist_and_be_relative() {
    assert_eq!(
        check("a,g,f,unverified,,Cargo.toml;crates,\n"),
        Vec::<String>::new()
    );
    assert_eq!(
        check("a,g,f,unverified,,no/such/path.rs,\n"),
        vec!["line 2: source path does not exist: no/such/path.rs"]
    );
    assert_eq!(
        check("a,g,f,unverified,,Cargo.toml;,\n"),
        vec!["line 2: empty source path"]
    );
    assert_eq!(
        check("a,g,f,unverified,,/etc/passwd,\n"),
        vec!["line 2: source path must be repository-relative: /etc/passwd"]
    );
    for bad in [
        "crates/../Cargo.toml",
        ".",
        "./Cargo.toml",
        "..\\Cargo.toml",
    ] {
        assert_eq!(
            check(&format!("a,g,f,unverified,,{bad},\n")),
            vec![format!(
                "line 2: source path must be repository-relative: {bad}"
            )]
        );
    }
}

#[test]
fn rule7_missing_rows_have_no_source() {
    assert_eq!(
        check("a,g,f,missing,,Cargo.toml,\n"),
        vec!["line 2: a missing row must have an empty source"]
    );
}

#[test]
fn rule8_file_shape() {
    assert_eq!(
        validate(&format!("{HEADER}\na,g,f,missing,,,"), &root()),
        vec!["line 2: file must end with a newline"]
    );
    assert_eq!(check("a,g,f,missing,,,\n\n"), vec!["line 3: blank line"]);
    assert_eq!(
        check("a,g,f,missing,,,\n\nb,g,f,missing,,,\n"),
        vec!["line 3: blank line"]
    );
    assert_eq!(
        check("a,g,f,missing,,,\r\n"),
        vec!["line 2: contains a carriage return"]
    );
}

#[test]
fn all_violations_are_reported() {
    let v = check("a,g,f,done,,,\na,g,f,missing,,Cargo.toml,\n");
    assert_eq!(
        v,
        vec![
            "line 2: unknown status \"done\"",
            "line 3: duplicate row a,g,f",
            "line 3: a missing row must have an empty source",
        ]
    );
}
