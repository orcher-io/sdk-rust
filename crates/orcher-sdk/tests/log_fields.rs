//! Every value written into a log field with `%` goes through `LogText`, so
//! that a line break in an id, a name or an error message can never end a
//! log line. A new `field = %value` fails here until it is wrapped.

use std::path::Path;

fn rust_files(dir: &Path, found: &mut Vec<std::path::PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            rust_files(&path, found);
        } else if path.extension().is_some_and(|e| e == "rs") {
            found.push(path);
        }
    }
}

#[test]
fn every_displayed_log_field_is_escaped() {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    rust_files(&src, &mut files);
    let mut bare = Vec::new();
    for file in files {
        let text = std::fs::read_to_string(&file).unwrap();
        for (number, line) in text.lines().enumerate() {
            let code = line.trim_start();
            if code.starts_with("//") {
                continue;
            }
            let mut rest = line;
            while let Some(at) = rest.find("= %") {
                let value = &rest[at + 3..];
                if !value.starts_with("LogText(")
                    && !value.starts_with("crate::log_text::LogText(")
                    && !value.starts_with("format_args!(")
                {
                    bare.push(format!("{}:{}: {}", file.display(), number + 1, code));
                }
                rest = value;
            }
        }
    }
    assert!(
        bare.is_empty(),
        "wrap these log fields in LogText:\n{}",
        bare.join("\n")
    );
}
