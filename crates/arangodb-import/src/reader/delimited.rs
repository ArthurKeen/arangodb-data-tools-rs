//! CSV/TSV reader.
//!
//! The first row is treated as the header; each subsequent row becomes a JSON
//! object keyed by the header fields. Field values are converted to JSON
//! numbers, booleans, and null when they unambiguously look like those types
//! (matching `arangoimport`'s default `--convert true` behavior); everything
//! else stays a string. Tokens with significant leading zeros (e.g. ZIP codes)
//! are preserved as strings.
//!
//! Attributes ArangoDB requires to be strings — `_key`, `_from`, `_to`, `_id`
//! — are never inferred: they take their column's raw text. A `_key` column of
//! `12345` sent as a JSON number is rejected by the server with "illegal
//! document key", so inferring it would make an ordinary CSV unloadable.
//!
//! A field equal to the configured NULL marker is `null` before any of that is
//! considered, in every column including the reserved ones.
//!
//! Columns can additionally be reshaped during the load (see
//! [`super::columns`]), in the order `arangoimport` uses: infer, then merge,
//! then rename, then remove.

use arangodb_tools_core::Error;
use async_stream::try_stream;
use csv_async::AsyncReaderBuilder;
use futures::StreamExt;
use serde_json::Value;
use tokio::io::AsyncRead;

use super::columns::{is_reserved_string_field, ColumnTransforms, ColumnType};
use super::dialect::DelimitedOptions;
use super::DocumentStream;

/// Reads delimited rows as JSON objects using the given field `delimiter`,
/// applying any column reshaping.
pub(super) fn read<R>(
    reader: R,
    delimiter: u8,
    transforms: ColumnTransforms,
    dialect: DelimitedOptions,
) -> DocumentStream
where
    R: AsyncRead + Unpin + Send + 'static,
{
    Box::pin(try_stream! {
        let separator = dialect.separator_or(delimiter);

        // Discard any preamble before the header. Done on a buffered reader so
        // the CSV parser still sees everything after it.
        let mut buffered = tokio::io::BufReader::new(reader);
        for line in 0..dialect.skip_lines {
            let mut discarded = String::new();
            let read = tokio::io::AsyncBufReadExt::read_line(&mut buffered, &mut discarded)
                .await
                .map_err(Error::from)?;
            if read == 0 {
                Err(Error::Parse {
                    message: format!(
                        "--skip-lines {} was asked for but the input ended after {} line(s)",
                        dialect.skip_lines, line
                    ),
                    line: Some(line + 1),
                    column: None,
                })?;
            }
        }

        // A header supplied by --headers-file replaces the one in the data,
        // which then has none of its own.
        let external_headers = match &dialect.header_line {
            Some(line) => Some(parse_header_line(line, separator, &dialect).await?),
            None => None,
        };

        let mut csv = AsyncReaderBuilder::new()
            .delimiter(separator)
            .quote(dialect.quote)
            .escape(dialect.backslash_escape.then_some(b'\\'))
            .has_headers(external_headers.is_none())
            // `flexible` lets a row carry a different field count; the check
            // below reports it unless --ignore-missing allows it.
            .flexible(true)
            .create_reader(buffered);

        // Lines already consumed before the first data row: the preamble that
        // --skip-lines discarded, plus the header if it came from the data.
        // A header given by --headers-file occupies no line in the file.
        let header_in_data = external_headers.is_none();
        let headers = match external_headers {
            Some(headers) => headers,
            // The header sits after the preamble, so its line is skip_lines + 1.
            None => csv
                .headers()
                .await
                .map_err(|err| header_error(err, dialect.skip_lines + 1))?
                .clone(),
        };

        // The line of the last input line accounted for so far.
        //
        // This used to be a record counter reported to the user as a line
        // number, which was right only for a file with no preamble, a header
        // of its own and no quoted field spanning lines. Each of those three
        // shifted every error's line silently.
        let mut line_no: u64 = dialect.skip_lines;
        if header_in_data {
            line_no += 1 + spanned_lines(&headers);
        }

        let mut records = csv.into_records();
        while let Some(record) = records.next().await {
            // This record begins on the next line.
            line_no += 1;
            let row_line = line_no;
            let record = record.map_err(|err| Error::Parse {
                message: format!("invalid delimited row: {}", csv_reason(&err)),
                line: Some(row_line),
                column: None,
            })?;
            // A quoted field may hold newlines, so a record can occupy more
            // than one line. Account for them before the next record.
            line_no += spanned_lines(&record);

            // A row whose field count differs from the header's silently
            // yields a document with attributes missing, or with surplus
            // values dropped. Neither shows up in a count, so it is an error
            // unless --ignore-missing allows it (matching arangoimport).
            if !dialect.ignore_missing && record.len() != headers.len() {
                Err(Error::Parse {
                    message: format!(
                        "row has {} field(s) but the header declares {}; pass \
                         --ignore-missing to load it anyway (surplus fields are \
                         dropped and absent ones omitted)",
                        record.len(),
                        headers.len()
                    ),
                    line: Some(row_line),
                    column: None,
                })?;
            }

            // 1. Decode every column under its ORIGINAL name. Merge templates
            //    reference source names, so they must be resolvable before any
            //    rename happens.
            let mut source = serde_json::Map::with_capacity(headers.len());
            for (name, field) in headers.iter().zip(record.iter()) {
                let target = transforms.target_name(name);
                let value = if dialect.is_null_marker(field) {
                    // Checked first: the marker says there is no value, so
                    // there is nothing to type. That holds for the reserved
                    // attributes too, where a null endpoint is a row with no
                    // edge and a null `_key` is refused by the server.
                    Value::Null
                } else if is_reserved_string_field(target) {
                    // Reserved attributes take raw text, never an inferred
                    // number: the server refuses a numeric `_key`.
                    Value::String(field.to_owned())
                } else {
                    match transforms.column_type(name) {
                        // An explicit --datatype is more specific than the
                        // global --convert and overrides it either way.
                        Some(kind) => coerce(field, kind, name, row_line)?,
                        None if dialect.convert => infer_scalar(field),
                        None => Value::String(field.to_owned()),
                    }
                };
                source.insert(name.to_owned(), value);
            }

            // 2. Merge, 3. rename, 4. remove.
            let mut object = serde_json::Map::with_capacity(headers.len());
            for (name, value) in &source {
                if transforms.is_removed(name) {
                    continue;
                }
                object.insert(transforms.target_name(name).to_owned(), value.clone());
            }
            transforms.apply_merges(&source, &mut object);

            yield Value::Object(object);
        }
    })
}

/// Converts a field to an explicitly requested type.
///
/// A non-empty value that cannot be represented is an error rather than a
/// silent fallback: the user asked for this type, and quietly storing
/// something else is how a load "succeeds" into a shape nothing downstream
/// expects.
///
/// An **empty** field is the exception and becomes `null`, because an empty
/// CSV field means "no value" and `null` is its faithful representation. This
/// applies even where the source schema declares the column NOT NULL, so an
/// unexpectedly empty required field is recorded rather than flagged — a
/// deliberate trade, since the alternative (arangoimport's) is to discard the
/// row.
fn coerce(field: &str, kind: ColumnType, column: &str, line: u64) -> Result<Value, Error> {
    let bad = |expected: &str| Error::Parse {
        message: format!(
            "column '{column}' value '{field}' is not a valid {expected} \
             (requested by --datatype {column}={expected}); use --datatype \
             {column}=string to keep it as text"
        ),
        line: Some(line),
        column: None,
    };
    match kind {
        ColumnType::String => Ok(Value::String(field.to_owned())),
        ColumnType::Number => {
            if field.is_empty() {
                return Ok(Value::Null);
            }
            if let Ok(int) = field.parse::<i64>() {
                return Ok(Value::from(int));
            }
            // Same exactness rule as `infer_scalar`: u64 next, because ArangoDB
            // stores it exactly. Asking for a number explicitly does not make a
            // lossy conversion acceptable — it only makes it harder to notice,
            // since the caller believes they pinned the type.
            if let Ok(uint) = field.parse::<u64>() {
                return Ok(Value::from(uint));
            }
            // A whole number past u64 has no exact numeric form. Detection keeps
            // the text; here the caller explicitly demanded a number, so
            // silently handing back a string would contradict the request just
            // as silently dropping digits would. Refuse and say what to do.
            if is_integral(field) {
                return Err(Error::Parse {
                    message: format!(
                        "column '{column}' value '{field}' is a whole number too large to \
                         store exactly (requested by --datatype {column}=number). No exact \
                         numeric form exists; use --datatype {column}=string to keep it as \
                         written."
                    ),
                    line: Some(line),
                    column: None,
                });
            }
            match field.parse::<f64>() {
                Ok(float) if float.is_finite() => Ok(Value::from(float)),
                _ => Err(bad("number")),
            }
        }
        ColumnType::Boolean => match field {
            "" => Ok(Value::Null),
            "true" | "1" => Ok(Value::Bool(true)),
            "false" | "0" => Ok(Value::Bool(false)),
            _ => Err(bad("boolean")),
        },
    }
}

/// Parses a header supplied by `--headers-file` using the same dialect as the
/// data, so a quoted or oddly-separated header is read the same way.
async fn parse_header_line(
    line: &str,
    separator: u8,
    dialect: &DelimitedOptions,
) -> Result<csv_async::StringRecord, Error> {
    let trimmed = line.trim_end_matches(['\n', '\r']).to_owned();
    let reader = AsyncReaderBuilder::new()
        .delimiter(separator)
        .quote(dialect.quote)
        .escape(dialect.backslash_escape.then_some(b'\\'))
        .has_headers(false)
        .flexible(true)
        .create_reader(std::io::Cursor::new(trimmed.into_bytes()));
    let mut records = reader.into_records();
    let record = records
        .next()
        .await
        .transpose()
        .map_err(|err| Error::config(format!("invalid header line: {err}")))?
        .ok_or_else(|| Error::config("the headers file is empty"))?;
    Ok(record)
}

/// Maps a CSV error encountered while reading headers into a parse error.
///
/// Takes the header's line rather than assuming 1: with `--skip-lines` the
/// header sits further down the file.
fn header_error(err: csv_async::Error, line: u64) -> Error {
    Error::Parse {
        message: format!("invalid delimited header: {}", csv_reason(&err)),
        line: Some(line),
        column: None,
    }
}

/// The reason for a CSV error, without the parser's own position.
///
/// The parser starts counting after any skipped preamble, so its line would
/// contradict the one we report.
fn csv_reason(err: &csv_async::Error) -> String {
    match err.kind() {
        csv_async::ErrorKind::Utf8 { err, .. } => err.to_string(),
        _ => err.to_string(),
    }
}

/// Counts the *extra* input lines a record occupies beyond its first.
///
/// A quoted field may contain newlines, which are preserved verbatim in the
/// parsed field (`\r\n` included, where only the `\n` is counted), so the
/// record's own text is an exact measure of how many lines it spanned.
///
/// Blank lines are **not** accounted for anywhere: the CSV parser discards
/// them without advancing its own position, so they are invisible from here.
/// See `docs/cli-reference.md` on blank lines.
fn spanned_lines(record: &csv_async::StringRecord) -> u64 {
    record
        .iter()
        .map(|field| field.matches('\n').count() as u64)
        .sum()
}

/// Converts a raw field into a JSON scalar, preserving ambiguous tokens as
/// strings.
fn infer_scalar(field: &str) -> Value {
    if field.is_empty() {
        return Value::Null;
    }
    match field {
        "true" => return Value::Bool(true),
        "false" => return Value::Bool(false),
        "null" => return Value::Null,
        _ => {}
    }
    if looks_numeric(field) {
        if let Ok(int) = field.parse::<i64>() {
            return Value::from(int);
        }
        // Unsigned, for whole numbers between i64::MAX and u64::MAX. ArangoDB
        // stores these exactly (verified on 3.12: u64::MAX round-trips), so
        // they stay numbers rather than becoming text.
        if let Ok(uint) = field.parse::<u64>() {
            return Value::from(uint);
        }
        // A whole number too large even for u64 cannot be represented exactly
        // by f64: `10000000000000000001` would come back as
        // `10000000000000000000`, losing the last digit with nothing to show
        // for it. Keep the text as written instead, so no digit is lost
        // silently. A value written with a decimal point or an exponent is
        // meant to be a float, so it still converts.
        if is_integral(field) {
            return Value::String(field.to_owned());
        }
        if let Ok(float) = field.parse::<f64>() {
            if float.is_finite() {
                return Value::from(float);
            }
        }
    }
    Value::String(field.to_owned())
}

/// Whether a token is a whole number: digits, with an optional sign.
///
/// Such a token is only worth converting when the conversion is exact: an
/// integer the caller wrote in full should not come back with fewer digits.
fn is_integral(token: &str) -> bool {
    let digits = token.strip_prefix(['+', '-']).unwrap_or(token);
    !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit())
}

/// Returns `true` if `token` should be treated as a number rather than a
/// string. Rejects tokens with significant leading zeros so identifiers like
/// `"007"` or `"0123"` keep their textual form.
fn looks_numeric(token: &str) -> bool {
    let digits = token.strip_prefix(['+', '-']).unwrap_or(token);
    let integer_part = digits.split(['.', 'e', 'E']).next().unwrap_or(digits);
    if integer_part.len() > 1 && integer_part.starts_with('0') {
        return false;
    }
    // A bare leading dot (".5") and other oddities are left to the numeric
    // parsers; this guard only filters leading-zero identifiers.
    true
}

#[cfg(test)]
mod tests {
    /// Reads a CSV with default transforms and dialect.
    fn ok_rows_default(input: &'static str) -> Vec<Value> {
        ok_rows(input, DelimitedOptions::default())
    }

    /// A whole number is only converted when the conversion is exact.
    ///
    /// Found via r2g, which hit the same defect from the other side: a CSV
    /// value above the 64-bit range was converted to a float and came back
    /// with digits missing. ArangoDB itself stores a u64 exactly (verified on
    /// 3.12: u64::MAX round-trips), so the range worth converting is wider
    /// than i64 — but past u64 the only lossless option is the text as
    /// written.
    #[test]
    fn whole_numbers_convert_only_when_exact() {
        let rows = ok_rows_default("a,b,c,d\n9223372036854775807,10000000000000000001,18446744073709551615,123456789012345678901234567890\n");
        let r = &rows[0];

        // i64 and u64 ranges stay numbers, exactly.
        assert_eq!(r["a"], Value::from(9_223_372_036_854_775_807_i64));
        assert_eq!(r["b"], Value::from(10_000_000_000_000_000_001_u64));
        assert_eq!(r["c"], Value::from(u64::MAX));

        // Beyond u64, a float would lose digits, so the text is kept.
        assert_eq!(
            r["d"],
            Value::String("123456789012345678901234567890".into()),
            "an integer too large for u64 must not become a lossy float"
        );
    }

    /// The exact boundaries of the converting range, as documented in
    /// `docs/cli-reference.md`. Pinned here so the table and the code cannot
    /// drift apart: the two values either side of each limit.
    #[test]
    fn conversion_boundaries_match_the_documented_table() {
        let rows = ok_rows_default(
            "min,below_min,max,above_max\n-9223372036854775808,-9223372036854775809,18446744073709551615,18446744073709551616\n",
        );
        let r = &rows[0];

        // i64::MIN converts; one less has no exact form, so it keeps its text.
        assert_eq!(r["min"], Value::from(i64::MIN));
        assert_eq!(
            r["below_min"],
            Value::String("-9223372036854775809".into()),
            "below i64::MIN is not a u64 either, so it must stay text"
        );

        // u64::MAX converts; one more keeps its text.
        assert_eq!(r["max"], Value::from(u64::MAX));
        assert_eq!(
            r["above_max"],
            Value::String("18446744073709551616".into()),
            "past u64::MAX the only lossless form is the text as written"
        );
    }

    /// A value written as a float is still a float: the caller asked for one.
    #[test]
    fn decimals_and_exponents_still_convert() {
        let rows = ok_rows_default("a,b,c\n1.5,1e30,-2.25\n");
        assert_eq!(rows[0]["a"], Value::from(1.5));
        assert!(rows[0]["b"].is_f64(), "exponent form stays a float");
        assert_eq!(rows[0]["c"], Value::from(-2.25));
    }

    /// A negative whole number below i64::MIN is not a u64 either, so it keeps
    /// its text rather than losing digits as a float.
    #[test]
    fn negative_integers_beyond_i64_keep_their_text() {
        let rows = ok_rows_default("a\n-10000000000000000001\n");
        assert_eq!(rows[0]["a"], Value::String("-10000000000000000001".into()));
    }

    /// Reads with an explicit dialect.
    fn read_dialect(input: &'static str, dialect: DelimitedOptions) -> Vec<Result<Value, Error>> {
        futures::executor::block_on(async {
            read(input.as_bytes(), b',', ColumnTransforms::default(), dialect)
                .collect::<Vec<_>>()
                .await
        })
    }

    fn ok_rows(input: &'static str, dialect: DelimitedOptions) -> Vec<Value> {
        read_dialect(input, dialect)
            .into_iter()
            .map(|r| r.expect("row parses"))
            .collect()
    }

    /// `--convert false` keeps every field as text. Detection is per value, so
    /// without this one column can hold a string in one row and a number in the
    /// next — which silently breaks an exact-match join on an identifier.
    #[test]
    fn convert_false_keeps_every_field_as_text() {
        let dialect = DelimitedOptions {
            convert: false,
            ..DelimitedOptions::default()
        };
        let rows = ok_rows("n,b,z,s\n42,true,null,text\n", dialect);
        assert_eq!(rows[0]["n"], Value::String("42".into()));
        assert_eq!(rows[0]["b"], Value::String("true".into()));
        assert_eq!(rows[0]["z"], Value::String("null".into()));
        assert_eq!(rows[0]["s"], Value::String("text".into()));
    }

    /// The per-value detection this exists to disable: one column, two types.
    #[test]
    fn conversion_on_can_give_one_column_two_types() {
        let rows = ok_rows("phone\n0123456789\n5551234\n", DelimitedOptions::default());
        assert!(rows[0]["phone"].is_string(), "leading zero stays text");
        assert!(
            rows[1]["phone"].is_number(),
            "the next row becomes a number"
        );

        // With conversion off, the column is consistent.
        let dialect = DelimitedOptions {
            convert: false,
            ..DelimitedOptions::default()
        };
        let consistent = ok_rows("phone\n0123456789\n5551234\n", dialect);
        assert!(consistent.iter().all(|r| r["phone"].is_string()));
    }

    /// A value that is no number at all is reported as that. It used to be
    /// called "a whole number too large to store exactly" unless it happened to
    /// contain a `.`, an `e` or an `E`.
    #[test]
    fn datatype_number_says_when_a_value_is_not_a_number() {
        let error_for = |field: &str| {
            let input: &'static str = Box::leak(format!("id,n\n1,\"{field}\"\n").into_boxed_str());
            let transforms =
                ColumnTransforms::new(&["n=number".to_string()], &[], &[], &[]).expect("valid");
            let rows: Vec<_> = futures::executor::block_on(async {
                read(
                    input.as_bytes(),
                    b',',
                    transforms,
                    DelimitedOptions::default(),
                )
                .collect()
                .await
            });
            rows[0].as_ref().expect_err("must refuse").to_string()
        };
        for field in [
            "abc", "hello", "1,000", " 5", "5 ", "12abc", "0x1F", "1.2.3", "-", "+", "NaN", "inf",
        ] {
            assert_eq!(
                error_for(field),
                format!(
                    "parse error at line 2: column 'n' value '{field}' is not a valid number \
                     (requested by --datatype n=number); use --datatype n=string to keep it \
                     as text"
                )
            );
            // Detection shares the whole-number check, and still keeps the text.
            assert_eq!(infer_scalar(field), Value::String(field.into()));
        }
        for field in ["99999999999999999999", "-99999999999999999999"] {
            let err = error_for(field);
            assert!(err.contains("too large to store exactly"), "{err}");
        }
    }

    /// `--datatype COLUMN=number` must be as lossless as detection is.
    ///
    /// cb490c7 fixed the exactness rule in `infer_scalar` and missed `coerce`,
    /// so the explicit path kept converting through f64: u64::MAX came back as
    /// 1.8446744073709552e+19. Pinning a column's type is what a careful user
    /// does to AVOID surprises, which made this the worse of the two paths to
    /// leave broken.
    #[test]
    fn datatype_number_is_lossless_or_refuses() {
        let coerce_n = |text: &'static str| {
            let transforms =
                ColumnTransforms::new(&["n=number".to_string()], &[], &[], &[]).expect("valid");
            // Leaked so the reader's `'static` bound is satisfied; a test may.
            let input: &'static [u8] =
                Box::leak(format!("n\n{text}\n").into_bytes().into_boxed_slice());
            futures::executor::block_on(async move {
                read(input, b',', transforms, DelimitedOptions::default())
                    .collect::<Vec<_>>()
                    .await
            })
            .into_iter()
            .next()
            .expect("one row")
        };

        // The u64 band converts exactly rather than rounding through f64.
        assert_eq!(
            coerce_n("18446744073709551615").expect("u64::MAX is exact")["n"],
            Value::from(u64::MAX)
        );

        // Past u64 there is no exact number, so it is refused with advice
        // rather than silently rounded.
        let err = coerce_n("123456789012345678901234567890").expect_err("must refuse");
        let msg = err.to_string();
        assert!(msg.contains("too large to store exactly"), "got: {msg}");
        // The requirement asks the error to name three things; pin each.
        assert!(msg.contains("'n'"), "must name the column: {msg}");
        assert!(
            msg.contains("--datatype n=number"),
            "must name the flag that caused it: {msg}"
        );
        assert!(
            msg.contains("--datatype n=string"),
            "must name the alternative: {msg}"
        );

        // An empty field is absence, not a value to convert: it stays null
        // even under an explicit override, as the requirement carves out.
        // Needs a second column: a lone empty field is a blank line, which the
        // CSV reader skips before any coercion happens.
        let transforms =
            ColumnTransforms::new(&["n=number".to_string()], &[], &[], &[]).expect("valid");
        let with_empty: Vec<Value> = futures::executor::block_on(async {
            read(
                "n,s\n,keep\n".as_bytes(),
                b',',
                transforms,
                DelimitedOptions::default(),
            )
            .collect::<Vec<_>>()
            .await
        })
        .into_iter()
        .map(|r| r.expect("empty field is allowed under --datatype=number"))
        .collect();
        assert_eq!(with_empty[0]["n"], Value::Null);

        // A value written as a float is still honoured: the caller wrote one.
        assert!(coerce_n("1e30").expect("float converts")["n"].is_f64());
    }

    /// An explicit `--datatype` is more specific than the global switch.
    #[test]
    fn datatype_overrides_convert_false() {
        let transforms =
            ColumnTransforms::new(&["n=number".to_string()], &[], &[], &[]).expect("valid");
        let dialect = DelimitedOptions {
            convert: false,
            ..DelimitedOptions::default()
        };
        let rows: Vec<Value> = futures::executor::block_on(async {
            read("n,s\n42,7\n".as_bytes(), b',', transforms, dialect)
                .collect::<Vec<_>>()
                .await
        })
        .into_iter()
        .map(|r| r.expect("parses"))
        .collect();
        assert_eq!(rows[0]["n"], Value::from(42), "the typed column converts");
        assert_eq!(
            rows[0]["s"],
            Value::String("7".into()),
            "the rest stay text"
        );
    }

    /// Reads with a NULL marker and column reshaping together.
    fn read_marked(
        input: &'static str,
        marker: &str,
        dialect: DelimitedOptions,
        (datatypes, translations, merges): (&[&str], &[&str], &[&str]),
    ) -> Vec<Result<Value, Error>> {
        let owned = |v: &[&str]| v.iter().map(|s| (*s).to_string()).collect::<Vec<_>>();
        let transforms =
            ColumnTransforms::new(&owned(datatypes), &owned(translations), &owned(merges), &[])
                .expect("valid transforms");
        let dialect = DelimitedOptions {
            null_value: Some(marker.to_string()),
            ..dialect
        };
        futures::executor::block_on(async {
            read(input.as_bytes(), b',', transforms, dialect)
                .collect::<Vec<_>>()
                .await
        })
    }

    fn column(rows: Vec<Result<Value, Error>>, name: &str) -> Vec<Value> {
        rows.into_iter()
            .map(|r| r.expect("row parses")[name].clone())
            .collect()
    }

    /// The case the option exists for: a nullable text column loads exactly.
    /// Without a marker each setting gets one kind of value wrong.
    #[test]
    fn null_value_makes_a_nullable_text_column_exact() {
        let input = "id,zip\n1,00789\n2,\n3,\\N\n4,\"\"\n5,true\n6,null\n";
        let got = column(
            read_marked(
                input,
                "\\N",
                DelimitedOptions::default(),
                (&["zip=string"], &[], &[]),
            ),
            "zip",
        );
        let text = |s: &str| Value::String(s.into());
        assert_eq!(
            got,
            vec![
                text("00789"),
                text(""),
                Value::Null,
                text(""),
                text("true"),
                text("null"),
            ],
            "only the marker is null; everything else keeps its text"
        );
    }

    /// The marker outranks every way a column can be typed.
    #[test]
    fn null_value_applies_whatever_the_column_type() {
        for datatype in ["v=string", "v=number", "v=boolean"] {
            let rows = read_marked(
                "k,v\na,NULL\n",
                "NULL",
                DelimitedOptions::default(),
                (&[datatype], &[], &[]),
            );
            assert_eq!(column(rows, "v"), vec![Value::Null], "{datatype}");
        }
        for convert in [true, false] {
            let dialect = DelimitedOptions {
                convert,
                ..DelimitedOptions::default()
            };
            let rows = read_marked("k,v\na,NULL\nb,x\n", "NULL", dialect, (&[], &[], &[]));
            assert_eq!(
                column(rows, "v"),
                vec![Value::Null, Value::String("x".into())],
                "convert={convert}"
            );
        }
    }

    /// Only the whole field counts, compared exactly: no trimming, no change
    /// of case, no substring.
    #[test]
    fn null_value_matches_the_whole_field_exactly() {
        let rows = read_marked(
            "k,v\na,null\nb, NULL\nc,NULLABLE\nd,NULL\n",
            "NULL",
            DelimitedOptions::default(),
            (&["v=string"], &[], &[]),
        );
        assert_eq!(
            column(rows, "v"),
            vec![
                Value::String("null".into()),
                Value::String(" NULL".into()),
                Value::String("NULLABLE".into()),
                Value::Null,
            ]
        );
    }

    /// The parser does not report quoting, so a quoted marker is null as well.
    /// Pinned because PostgreSQL differs, and the documentation says so.
    #[test]
    fn a_quoted_marker_is_null_too() {
        let rows = read_marked(
            "k,v\na,\"\\N\"\n",
            "\\N",
            DelimitedOptions::default(),
            (&["v=string"], &[], &[]),
        );
        assert_eq!(column(rows, "v"), vec![Value::Null]);
    }

    /// Backslash escaping happens only inside quotes, so MySQL's unquoted `\N`
    /// still matches while a quoted one has already been unescaped to `N`.
    #[test]
    fn null_value_works_with_backslash_escape() {
        let dialect = DelimitedOptions {
            backslash_escape: true,
            ..DelimitedOptions::default()
        };
        let rows = read_marked(
            "k,v\na,\\N\nb,\"\\N\"\nc,\"say \\\"hi\\\"\"\n",
            "\\N",
            dialect,
            (&["v=string"], &[], &[]),
        );
        assert_eq!(
            column(rows, "v"),
            vec![
                Value::Null,
                Value::String("N".into()),
                Value::String("say \"hi\"".into()),
            ]
        );
    }

    /// An empty marker makes every empty field null, even in a string column.
    #[test]
    fn an_empty_marker_makes_empty_fields_null() {
        let rows = read_marked(
            "k,v\na,\nb,\"\"\nc,true\n",
            "",
            DelimitedOptions::default(),
            (&["v=string"], &[], &[]),
        );
        assert_eq!(
            column(rows, "v"),
            vec![Value::Null, Value::Null, Value::String("true".into())]
        );
    }

    /// Reserved attributes take raw text, but the marker is not text: a null
    /// endpoint is what the edge check skips. Kept as text, `NULL` would load as
    /// an edge to a document called `NULL`, and `\N` would fail as an illegal key.
    #[test]
    fn null_value_reaches_reserved_attributes_and_merges() {
        let rows: Vec<Value> = read_marked(
            "src,dst\n1,\\N\n",
            "\\N",
            DelimitedOptions::default(),
            (&[], &["src=_from", "dst=_to"], &["label=[src]-[dst]"]),
        )
        .into_iter()
        .map(|r| r.expect("row parses"))
        .collect();
        assert_eq!(rows[0]["_from"], Value::String("1".into()));
        assert_eq!(rows[0]["_to"], Value::Null);
        assert_eq!(
            rows[0]["label"],
            Value::String("1-".into()),
            "a null contributes nothing to a merge, as an empty field does"
        );
    }

    /// The marker describes data, so a column may still be called that.
    #[test]
    fn null_value_does_not_apply_to_the_header() {
        let rows = read_marked(
            "k,NULL\na,b\n",
            "NULL",
            DelimitedOptions::default(),
            (&[], &[], &[]),
        );
        assert_eq!(column(rows, "NULL"), vec![Value::String("b".into())]);
    }

    #[test]
    fn separator_and_quote_are_configurable() {
        let dialect = DelimitedOptions {
            separator: Some(b';'),
            quote: b'\'',
            ..DelimitedOptions::default()
        };
        let rows = ok_rows("a;b\n'x;y';2\n", dialect);
        assert_eq!(
            rows[0]["a"],
            Value::String("x;y".into()),
            "quoted separator"
        );
        assert_eq!(rows[0]["b"], Value::from(2));
    }

    #[test]
    fn backslash_escapes_quotes_when_asked() {
        let dialect = DelimitedOptions {
            backslash_escape: true,
            ..DelimitedOptions::default()
        };
        let rows = ok_rows("a\n\"he said \\\"hi\\\"\"\n", dialect);
        assert_eq!(rows[0]["a"], Value::String("he said \"hi\"".into()));
    }

    /// The header is whatever follows the skipped lines, as in arangoimport.
    #[test]
    fn skip_lines_discards_a_preamble_before_the_header() {
        let dialect = DelimitedOptions {
            skip_lines: 2,
            ..DelimitedOptions::default()
        };
        let rows = ok_rows("junk one\njunk two\nk,v\nr1,hello\n", dialect);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["k"], Value::String("r1".into()));
        assert_eq!(rows[0]["v"], Value::String("hello".into()));
    }

    /// Skipping past the end is an error rather than an empty import that
    /// looks successful.
    #[test]
    fn skipping_past_the_end_is_an_error() {
        let dialect = DelimitedOptions {
            skip_lines: 10,
            ..DelimitedOptions::default()
        };
        let err = read_dialect("only,one\nrow,here\n", dialect)
            .into_iter()
            .next()
            .expect("a result")
            .expect_err("must fail");
        assert!(err.to_string().contains("--skip-lines"), "{err}");
    }

    /// A header supplied from elsewhere, for a file that has none.
    #[test]
    fn an_external_header_names_the_columns() {
        let dialect = DelimitedOptions {
            header_line: Some("first,second".to_string()),
            ..DelimitedOptions::default()
        };
        let rows = ok_rows("a,1\nb,2\n", dialect);
        assert_eq!(rows.len(), 2, "no row is consumed as a header");
        assert_eq!(rows[0]["first"], Value::String("a".into()));
        assert_eq!(rows[0]["second"], Value::from(1));
    }

    /// A ragged row is an error by default. Previously a short row silently
    /// produced a document with attributes missing and a long row silently
    /// discarded the surplus, neither visible in a count.
    #[test]
    fn a_ragged_row_is_an_error_by_default() {
        for input in ["k,v,w\nshort\n", "k,v,w\na,1,2,surplus\n"] {
            let err = read_dialect(input, DelimitedOptions::default())
                .into_iter()
                .find_map(Result::err)
                .unwrap_or_else(|| panic!("expected a failure for {input:?}"));
            let text = err.to_string();
            assert!(text.contains("header declares"), "{text}");
            assert!(
                text.contains("--ignore-missing"),
                "names the opt-out: {text}"
            );
        }
    }

    #[test]
    fn ignore_missing_loads_a_ragged_row() {
        let dialect = DelimitedOptions {
            ignore_missing: true,
            ..DelimitedOptions::default()
        };
        let rows = ok_rows("k,v,w\nshort\n", dialect);
        assert_eq!(rows[0]["k"], Value::String("short".into()));
        assert!(rows[0].get("v").is_none(), "absent columns are omitted");
    }

    use super::super::columns::ColumnTransforms;

    /// Reads with transforms, for the reshaping tests.
    fn read_with(input: &'static str, specs: (&[&str], &[&str], &[&str], &[&str])) -> Vec<Value> {
        let owned = |v: &[&str]| v.iter().map(|s| (*s).to_string()).collect::<Vec<_>>();
        let transforms = ColumnTransforms::new(
            &owned(specs.0),
            &owned(specs.1),
            &owned(specs.2),
            &owned(specs.3),
        )
        .expect("valid transforms");
        futures::executor::block_on(async {
            read(
                input.as_bytes(),
                b',',
                transforms,
                DelimitedOptions::default(),
            )
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .map(|r| r.expect("row parses"))
            .collect()
        })
    }

    /// The defect r2g reported: a numeric-looking key column became a JSON
    /// number, and ArangoDB rejects that with "illegal document key" (1221).
    /// Reserved attributes must take raw text instead.
    #[test]
    fn reserved_attributes_are_never_inferred_as_numbers() {
        let rows = read_with("_key,_from,_to,n\n12345,100,200,7\n", (&[], &[], &[], &[]));
        assert_eq!(rows[0]["_key"], Value::String("12345".into()));
        assert_eq!(rows[0]["_from"], Value::String("100".into()));
        assert_eq!(rows[0]["_to"], Value::String("200".into()));
        // An ordinary column is still inferred, or the fix would be too broad.
        assert_eq!(rows[0]["n"], Value::from(7));
    }

    /// The same protection must apply when a column is *renamed* into a
    /// reserved attribute, which is how a CSV dump actually supplies keys.
    #[test]
    fn a_column_translated_into_a_reserved_attribute_stays_a_string() {
        let rows = read_with("id,name\n12345,alice\n", (&[], &["id=_key"], &[], &[]));
        assert_eq!(rows[0]["_key"], Value::String("12345".into()));
        assert!(rows[0].get("id").is_none(), "the source name is gone");
    }

    #[test]
    fn datatype_forces_a_column_type() {
        let rows = read_with(
            "a,b,c\n42,1,x\n",
            (&["a=string", "b=boolean"], &[], &[], &[]),
        );
        assert_eq!(rows[0]["a"], Value::String("42".into()));
        assert_eq!(rows[0]["b"], Value::Bool(true));
        assert_eq!(rows[0]["c"], Value::String("x".into()));
    }

    /// A value that cannot be the requested type is an error, not a silent
    /// fallback to string.
    #[test]
    fn datatype_rejects_a_value_it_cannot_convert() {
        let owned = |v: &[&str]| v.iter().map(|s| (*s).to_string()).collect::<Vec<_>>();
        let transforms =
            ColumnTransforms::new(&owned(&["a=number"]), &[], &[], &[]).expect("valid");
        let rows: Vec<_> = futures::executor::block_on(async {
            read(
                "a\nnot-a-number\n".as_bytes(),
                b',',
                transforms,
                DelimitedOptions::default(),
            )
            .collect::<Vec<_>>()
            .await
        });
        let err = rows[0].as_ref().expect_err("must fail").to_string();
        assert!(err.contains("not a valid number"), "{err}");
        let err = coerce("maybe", ColumnType::Boolean, "b", 2)
            .expect_err("must fail")
            .to_string();
        assert!(err.contains("not a valid boolean"), "{err}");
        assert!(
            err.contains("use --datatype b=string"),
            "names the alternative: {err}"
        );
        assert!(
            err.contains("--datatype"),
            "names the flag that asked: {err}"
        );
    }

    #[test]
    fn remove_attribute_drops_the_column() {
        let rows = read_with("a,b\n1,2\n", (&[], &[], &[], &["b"]));
        assert!(rows[0].get("b").is_none());
        assert_eq!(rows[0]["a"], Value::from(1));
    }

    /// Merging runs before renaming, so a template may reference a column that
    /// is also being renamed — the composite-key case.
    #[test]
    fn merge_runs_before_translate_so_both_survive() {
        let rows = read_with(
            "id,name\n7,alice\n",
            (&[], &["id=ident"], &["_key=[id]_[name]"], &[]),
        );
        assert_eq!(rows[0]["_key"], Value::String("7_alice".into()));
        assert_eq!(rows[0]["ident"], Value::from(7), "the rename still applied");
    }

    /// A zero-padded value forced to a number parses correctly.
    ///
    /// This is where `arangoimport` loses data. It substitutes the raw CSV
    /// token into its JSON request body, so a token that is not a legal JSON
    /// value for the requested type produces a malformed body, which it then
    /// fails to parse and **drops that row** — logging a warning but exiting
    /// 0, so a script under `set -euo pipefail` continues and reports success.
    /// Verified against ArangoDB 3.12.4 for both `00042` (not a legal JSON
    /// number) and an empty field, which yields `["2",]`. Three rows in, two
    /// stored, exit code 0 in each case.
    ///
    /// Parsing to `42` is both correct and lossless for the caller's stated
    /// intent, so no row is lost.
    #[test]
    fn a_zero_padded_value_forced_to_number_parses_rather_than_failing() {
        let rows = read_with("id,fk\n1003,00042\n", (&["fk=number"], &[], &[], &[]));
        assert_eq!(rows[0]["fk"], Value::from(42));
        assert_eq!(rows.len(), 1, "the row survives");
    }

    /// Leading zeros are preserved, unlike arangoimport which coerces `00789`
    /// to `789`. This is deliberate — losing them corrupts ZIP codes and
    /// zero-padded identifiers — and `--datatype col=string` reconciles the
    /// two tools when byte-for-byte parity is wanted.
    #[test]
    fn leading_zeros_are_preserved_and_datatype_reconciles_the_difference() {
        let plain = read_with("id\n00789\n", (&[], &[], &[], &[]));
        assert_eq!(plain[0]["id"], Value::String("00789".into()));

        let merged = read_with("id\n00789\n", (&["id=string"], &[], &["_key=[id]"], &[]));
        assert_eq!(merged[0]["_key"], Value::String("00789".into()));
    }

    use super::*;
    use arangodb_tools_core::Result;

    async fn collect(input: &'static str, delimiter: u8) -> Vec<Result<Value>> {
        read(
            input.as_bytes(),
            delimiter,
            ColumnTransforms::default(),
            DelimitedOptions::default(),
        )
        .collect()
        .await
    }

    #[tokio::test]
    async fn reads_csv_rows_as_objects() {
        let docs = collect("name,age\nalice,30\nbob,25\n", b',').await;
        assert_eq!(docs.len(), 2);
        let alice = docs[0].as_ref().unwrap();
        assert_eq!(alice["name"], "alice");
        assert_eq!(alice["age"], 30);
    }

    #[tokio::test]
    async fn converts_scalar_types() {
        let docs = collect("s,i,f,b,empty\nx,42,3.5,true,\n", b',').await;
        let row = docs[0].as_ref().unwrap();
        assert_eq!(row["s"], "x");
        assert_eq!(row["i"], 42);
        assert_eq!(row["f"], 3.5);
        assert_eq!(row["b"], Value::Bool(true));
        assert_eq!(row["empty"], Value::Null);
    }

    #[tokio::test]
    async fn preserves_leading_zero_tokens_as_strings() {
        let docs = collect("zip\n00123\n", b',').await;
        assert_eq!(docs[0].as_ref().unwrap()["zip"], "00123");
    }

    #[tokio::test]
    async fn handles_quoted_fields_with_delimiters_and_newlines() {
        let docs = collect("name,note\n\"a,b\",\"line1\nline2\"\n", b',').await;
        let row = docs[0].as_ref().unwrap();
        assert_eq!(row["name"], "a,b");
        assert_eq!(row["note"], "line1\nline2");
    }

    #[tokio::test]
    async fn reads_tsv_with_tab_delimiter() {
        let docs = collect("a\tb\n1\t2\n", b'\t').await;
        let row = docs[0].as_ref().unwrap();
        assert_eq!(row["a"], 1);
        assert_eq!(row["b"], 2);
    }

    /// Parse errors must name the line the operator will find the bad row on.
    ///
    /// `row_no` was a record counter rendered to the user as a line number,
    /// and the `line` field was never displayed, so the drift was invisible:
    /// every case below reported line 3. A preamble, an external header and a
    /// quoted field spanning lines each shifted it independently.
    #[test]
    fn parse_errors_report_the_true_physical_line() {
        // Each input's LAST line is a ragged row; `want` is its true line.
        let cases: &[(&str, &'static str, u64, DelimitedOptions)] = &[
            (
                "no preamble, header in data",
                "a,b\n1,x\n2\n",
                3,
                DelimitedOptions::default(),
            ),
            (
                "--skip-lines moves the header down the file",
                "junk\njunk\na,b\n1,x\n2\n",
                5,
                DelimitedOptions {
                    skip_lines: 2,
                    ..DelimitedOptions::default()
                },
            ),
            (
                "an external header occupies no line in the data",
                "1,x\n2\n",
                2,
                DelimitedOptions {
                    header_line: Some("a,b".to_string()),
                    ..DelimitedOptions::default()
                },
            ),
            (
                "a quoted field spanning lines advances the count",
                "a,b\n1,\"x\ny\"\n2\n",
                4,
                DelimitedOptions::default(),
            ),
            (
                "two quoted newlines advance it by two",
                "a,b\n1,\"x\ny\nz\"\n2\n",
                5,
                DelimitedOptions::default(),
            ),
        ];

        for (label, input, want, dialect) in cases {
            let reported = read_dialect(input, dialect.clone())
                .into_iter()
                .find_map(|r| match r {
                    Err(Error::Parse { line, .. }) => line,
                    _ => None,
                });
            assert_eq!(reported, Some(*want), "{label}");
        }
    }

    /// The position reaches the user, which is the whole point: it was
    /// computed at every call site and rendered at none.
    #[test]
    fn the_reported_line_is_visible_in_the_error_text() {
        let err = read_dialect("a,b\n1,x\n2\n", DelimitedOptions::default())
            .into_iter()
            .find_map(Result::err)
            .expect("the ragged row is an error");
        assert!(
            err.to_string().contains("at line 3"),
            "the operator must be told where to look: {err}"
        );
    }

    /// An undecodable row names one line, the file's, not also the parser's.
    #[test]
    fn undecodable_text_names_only_the_line_in_the_file() {
        for (input, want) in [
            (&b"junk\njunk\na,b\n1,x\n2,\xff\n"[..], "at line 5:"),
            (&b"junk\njunk\na,\xff\n1,x\n"[..], "at line 3:"),
        ] {
            let dialect = DelimitedOptions {
                skip_lines: 2,
                ..DelimitedOptions::default()
            };
            let text = futures::executor::block_on(async {
                read(input, b',', ColumnTransforms::default(), dialect)
                    .collect::<Vec<_>>()
                    .await
            })
            .into_iter()
            .find_map(Result::err)
            .expect("invalid UTF-8 is an error")
            .to_string();
            assert!(text.contains(want), "{text}");
            assert_eq!(text.matches("line ").count(), 1, "one position: {text}");
        }
    }

    /// A blank line is discarded by the CSV parser without advancing its
    /// position, so it is invisible to us and the lines after one are
    /// reported low by the number of blanks above them.
    ///
    /// This is pinned rather than fixed: counting blanks exactly would need a
    /// quote-aware scan of our own in front of the parser.
    /// `docs/cli-reference.md` documents the limit. If a
    /// future csv-async advances its position over blank lines, this test
    /// fails and the limitation can be dropped.
    #[test]
    fn blank_lines_are_not_counted_and_the_limit_is_known() {
        let reported = read_dialect("a,b\n1,x\n\n2\n", DelimitedOptions::default())
            .into_iter()
            .find_map(|r| match r {
                Err(Error::Parse { line, .. }) => line,
                _ => None,
            });
        // The ragged row is truly on line 4; the blank line above is not seen.
        assert_eq!(reported, Some(3), "known: blank lines are not counted");
    }
}
