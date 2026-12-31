//! Hermetic checks on the CLI's argument surface.
//!
//! These need no server: they assert that the parser itself is well-formed and
//! that credential conflicts are rejected before any connection is attempted.

use std::process::Command;

const ARANGOX: &str = env!("CARGO_BIN_EXE_arangox");

/// An output path inside the per-test temp dir.
///
/// These checks only exercise argument parsing, but the binary still runs, so
/// any destination they name is really created. Pointing them at the temp dir
/// keeps the repository clean — an earlier version used `-`, which is a literal
/// file path here rather than stdout, and left a file named `-` behind.
fn temp_output(name: &str) -> String {
    std::env::temp_dir()
        .join(format!("arangox-cli-contract-{name}"))
        .to_string_lossy()
        .into_owned()
}

/// Runs `arangox` with `args` from the temp dir and returns
/// `(stdout + stderr, exit_ok)`.
fn run(args: &[&str]) -> (String, bool) {
    let out = Command::new(ARANGOX)
        .args(args)
        .current_dir(std::env::temp_dir())
        .output()
        .expect("arangox binary runs");
    let mut text = String::from_utf8_lossy(&out.stdout).into_owned();
    text.push_str(&String::from_utf8_lossy(&out.stderr));
    (text, out.status.success())
}

/// `--output` is a destination path on `dump`/`export`, while the global
/// presentation flag is `--output-format`. When the global flag was also named
/// `--output`, clap's `global = true` propagation produced two definitions of
/// the id `output` with different types, and *every* `dump`/`export` run
/// panicked at parse time with "Mismatch between definition and access".
///
/// The panic was invisible to the rest of the suite because the only CLI test
/// exercised `import`, which has no `--output`. These assertions pin the shape
/// that keeps the two apart.
#[test]
fn dump_and_export_accept_output_as_a_destination_path() {
    let dump_out = temp_output("dump");
    let export_out = temp_output("export");
    for args in [
        vec!["dump", "--output", dump_out.as_str()],
        vec![
            "export",
            "--query",
            "RETURN 1",
            "--output",
            export_out.as_str(),
        ],
    ] {
        let (text, _) = run(&args);
        assert!(
            !text.contains("Mismatch between definition and access"),
            "clap arg-id collision regressed for `{}`:\n{text}",
            args[0]
        );
        assert!(
            !text.contains("unexpected argument '--output'"),
            "`{}` must accept --output as its destination:\n{text}",
            args[0]
        );
    }
}

#[test]
fn global_output_format_flag_is_accepted_before_a_subcommand() {
    let (text, _) = run(&["--output-format", "json", "import", "--collection", "c"]);
    assert!(
        !text.contains("unexpected argument"),
        "--output-format must be a global flag:\n{text}"
    );
}

#[test]
fn conflicting_credential_sources_are_rejected_by_name() {
    let (text, ok) = run(&[
        "export",
        "--query",
        "RETURN 1",
        "--output",
        &temp_output("conflict"),
        "--username",
        "root",
        "--jwt-secret-env",
        "SOME_VAR",
    ]);
    assert!(!ok, "conflicting credentials must fail");
    assert!(
        text.contains("conflicting authentication options"),
        "error must name the conflict:\n{text}"
    );
    // Both offending flags are named, so the user does not have to guess which
    // one was ignored — the ambiguity this check exists to prevent.
    assert!(text.contains("--username"), "names --username:\n{text}");
    assert!(
        text.contains("--jwt-secret-env"),
        "names --jwt-secret-env:\n{text}"
    );
}

#[test]
fn auth_jwt_without_a_username_explains_the_alternatives() {
    let (text, ok) = run(&[
        "export",
        "--query",
        "RETURN 1",
        "--output",
        &temp_output("authjwt"),
        "--auth",
        "jwt",
    ]);
    assert!(!ok, "--auth jwt without --username must fail");
    assert!(
        text.contains("--auth jwt requires --username"),
        "error must say what is missing:\n{text}"
    );
    assert!(
        text.contains("--jwt-secret-file"),
        "error must point at the superuser-JWT alternative:\n{text}"
    );
}

#[test]
fn an_unset_credential_variable_names_the_variable() {
    let (text, ok) = run(&[
        "export",
        "--query",
        "RETURN 1",
        "--output",
        &temp_output("conflict"),
        "--jwt-secret-env",
        "DEFINITELY_UNSET_VAR_FOR_TEST",
    ]);
    assert!(!ok, "an unset credential variable must fail");
    assert!(
        text.contains("DEFINITELY_UNSET_VAR_FOR_TEST"),
        "error must name the missing variable:\n{text}"
    );
}

/// A CSV-only option on JSON input would otherwise be ignored without a word,
/// leaving the user believing the markers in the file had been handled.
#[test]
fn null_value_is_refused_for_input_that_is_not_delimited() {
    let input = temp_output("null-value.jsonl");
    std::fs::write(&input, "{\"a\":\"\\\\N\"}\n").expect("fixture written");
    let (text, ok) = run(&[
        "import",
        "--collection",
        "c",
        "--input",
        input.as_str(),
        "--null-value",
        "\\N",
    ]);
    let _ = std::fs::remove_file(&input);
    assert!(!ok, "must fail:\n{text}");
    assert!(text.contains("--null-value"), "names the flag:\n{text}");
    assert!(text.contains("CSV/TSV input only"), "says why:\n{text}");
}

/// Doc comments on clap types are the help text, so a note for developers there
/// is shown to users: `import --help` once explained why its variant is boxed.
/// A subcommand's description is one line; anything after it is such a note.
#[test]
fn a_subcommand_description_is_one_line() {
    for args in [
        vec!["import"],
        vec!["export"],
        vec!["dump"],
        vec!["restore"],
        vec!["rdf"],
        vec!["rdf", "import"],
        vec!["graph"],
        vec!["graph", "create"],
        vec!["graph", "drop"],
    ] {
        let mut with_help = args.clone();
        with_help.push("--help");
        let (text, ok) = run(&with_help);
        assert!(ok, "{args:?}: {text}");
        let description = text.split("Usage:").next().unwrap_or_default().trim();
        assert_eq!(description.lines().count(), 1, "{args:?}: {description}");
    }
}
