//! A Go source file as protogen's `GeneratedFile` builds it: lines printed in order, the imports
//! that qualifying identifiers adds, and the file gofmt makes of them. The generated code only
//! takes a few shapes, so it is laid out as gofmt lays them out rather than parsed and printed.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt::Write as _;

use super::names::{UNIVERSE, clean_package_name, path_base, quoted};
use super::protogen::GoIdent;

/// One printed line.
enum Line {
    Blank,
    /// Text, `indent` tabs deep once formatted.
    Text {
        indent: usize,
        text: String,
    },
    /// A line of two columns that gofmt aligns with the lines around it: a constant and its
    /// `= value`, or a struct field and its type.
    Cell {
        indent: usize,
        name: String,
        assign: bool,
        rest: String,
    },
}

/// A generated Go file.
pub struct Source {
    /// The import path of the file's own package, whose identifiers need no qualifier.
    import_path: String,
    /// The name each imported package goes by, by import path.
    package_names: HashMap<String, String>,
    /// The names taken, those of Go's universe scope included.
    used: HashSet<String>,
    lines: Vec<Line>,
}

impl Source {
    pub fn new(import_path: &str) -> Self {
        Self {
            import_path: import_path.to_owned(),
            package_names: HashMap::new(),
            used: UNIVERSE.iter().map(|&name| name.to_owned()).collect(),
            lines: Vec::new(),
        }
    }

    /// `QualifiedGoIdent`: how the file names `ident`, importing its package the first time, under
    /// the base of its import path, numbered when that is taken.
    pub fn qualified(&mut self, ident: &GoIdent) -> String {
        if ident.import_path == self.import_path {
            return ident.name.clone();
        }
        if let Some(package_name) = self.package_names.get(&ident.import_path) {
            return format!("{package_name}.{}", ident.name);
        }
        let original = clean_package_name(path_base(&ident.import_path));
        let mut package_name = original.clone();
        let mut number = 1u32;
        while self.used.contains(&package_name) {
            package_name = format!("{original}{number}");
            number = number.saturating_add(1);
        }
        self.used.insert(package_name.clone());
        self.package_names
            .insert(ident.import_path.clone(), package_name.clone());
        format!("{package_name}.{}", ident.name)
    }

    /// Prints `text`, `indent` tabs deep once formatted.
    pub fn line(&mut self, indent: usize, text: impl Into<String>) {
        self.lines.push(Line::Text {
            indent,
            text: text.into(),
        });
    }

    pub fn blank(&mut self) {
        self.lines.push(Line::Blank);
    }

    /// Prints a constant and its value, aligned with the constants around it once formatted.
    pub fn constant(&mut self, indent: usize, name: impl Into<String>, value: impl Into<String>) {
        self.lines.push(Line::Cell {
            indent,
            name: name.into(),
            assign: true,
            rest: value.into(),
        });
    }

    /// Prints a struct field and its type, aligned with the fields around it once formatted.
    pub fn field(&mut self, indent: usize, name: impl Into<String>, field_type: impl Into<String>) {
        self.lines.push(Line::Cell {
            indent,
            name: name.into(),
            assign: false,
            rest: field_type.into(),
        });
    }

    /// The file's content. A `.go` file is formatted as protogen formats it, with gofmt's layout
    /// and the imports after the package clause, which `header` (the lines up to and including the
    /// package clause) ends with. Any other file is the lines as printed.
    pub fn content(&self, header: &[&str], go: bool) -> String {
        let mut out = String::new();
        for line in header {
            out.push_str(line);
            out.push('\n');
        }
        if !go {
            out.push('\n');
            for line in &self.lines {
                match line {
                    Line::Blank => {}
                    Line::Text { text, .. } => out.push_str(text),
                    Line::Cell {
                        name, assign, rest, ..
                    } => {
                        let separator = if *assign { " = " } else { " " };
                        let _ = write!(out, "{name}{separator}{rest}");
                    }
                }
                out.push('\n');
            }
            return out;
        }
        out.push('\n');
        // protogen imports every package by name, in the order of the import paths.
        let imports: BTreeMap<&str, &str> = self
            .package_names
            .iter()
            .map(|(path, name)| (path.as_str(), name.as_str()))
            .collect();
        if !imports.is_empty() {
            out.push_str("import (\n");
            for (path, name) in imports {
                let _ = writeln!(out, "\t{name} {}", quoted(path));
            }
            out.push_str(")\n\n");
        }
        self.format_body(&mut out);
        let trimmed = out.trim_end_matches('\n').len();
        out.truncate(trimmed);
        out.push('\n');
        out
    }

    /// Lays out the lines as gofmt would.
    fn format_body(&self, out: &mut String) {
        let mut index = 0usize;
        while let Some(line) = self.lines.get(index) {
            index = index.saturating_add(1);
            match line {
                Line::Blank => out.push('\n'),
                Line::Text { indent, text } => {
                    // gofmt closes an empty group on the line that opens it.
                    if text == "const ("
                        && matches!(
                            self.lines.get(index),
                            Some(Line::Text { text, .. }) if text == ")"
                        )
                    {
                        index = index.saturating_add(1);
                        indented(out, *indent, "const ()");
                    } else {
                        indented(out, *indent, text);
                    }
                }
                Line::Cell { .. } => {
                    // A run of cells is aligned on its widest name.
                    let start = index.saturating_sub(1);
                    let end = self
                        .lines
                        .iter()
                        .skip(start)
                        .position(|line| !matches!(line, Line::Cell { .. }))
                        .map_or(self.lines.len(), |length| start.saturating_add(length));
                    let cells = self.lines.get(start..end).unwrap_or_default();
                    let width = cells
                        .iter()
                        .filter_map(|cell| match cell {
                            Line::Cell { name, .. } => Some(name.chars().count()),
                            _ => None,
                        })
                        .max()
                        .unwrap_or_default();
                    for cell in cells {
                        if let Line::Cell {
                            indent,
                            name,
                            assign,
                            rest,
                        } = cell
                        {
                            let rest = if *assign {
                                format!("= {rest}")
                            } else {
                                rest.clone()
                            };
                            indented(out, *indent, &format!("{name:<width$} {rest}"));
                        }
                    }
                    index = end;
                }
            }
        }
    }
}

/// Writes `text` on a line of its own, `indent` tabs deep.
fn indented(out: &mut String, indent: usize, text: &str) {
    for _ in 0..indent {
        out.push('\t');
    }
    out.push_str(text);
    out.push('\n');
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ident(name: &str, import_path: &str) -> GoIdent {
        GoIdent {
            name: name.to_owned(),
            import_path: import_path.to_owned(),
        }
    }

    #[test]
    fn imports_take_numbered_names_once_a_name_is_taken() {
        let mut source = Source::new("example.com/own");
        assert_eq!(source.qualified(&ident("A", "example.com/own")), "A");
        assert_eq!(source.qualified(&ident("B", "a.com/shared")), "shared.B");
        assert_eq!(source.qualified(&ident("C", "b.com/shared")), "shared1.C");
        assert_eq!(source.qualified(&ident("D", "a.com/shared")), "shared.D");
        // Go's predeclared names are taken from the start.
        assert_eq!(
            source.qualified(&ident("E", "example.com/string")),
            "string1.E"
        );
        assert_eq!(
            source.qualified(&ident("F", "example.com/trevrpc-go")),
            "trevrpc_go.F"
        );
    }

    #[test]
    fn formatting_aligns_cells_and_closes_empty_groups() {
        let mut source = Source::new("example.com/own");
        let context = source.qualified(&ident("Context", "context"));
        source.line(0, "const (");
        source.constant(1, "A_B", "\"/a/B\"");
        source.constant(1, "A_LongerName", "\"/a/LongerName\"");
        source.line(0, ")");
        source.blank();
        source.line(0, "const (");
        source.line(0, ")");
        source.blank();
        source.line(0, "type T struct {");
        source.field(1, "transport", "x.Transport");
        source.field(1, "options", "[]x.CallOption");
        source.line(0, "}");
        source.line(0, format!("var _ {context}"));
        source.blank();
        let header = ["// header", "", "package own"];
        assert_eq!(
            source.content(&header, true),
            "// header\n\npackage own\n\nimport (\n\tcontext \"context\"\n)\n\n\
             const (\n\tA_B          = \"/a/B\"\n\tA_LongerName = \"/a/LongerName\"\n)\n\n\
             const ()\n\n\
             type T struct {\n\ttransport x.Transport\n\toptions   []x.CallOption\n}\n\
             var _ context.Context\n"
        );
        assert_eq!(
            source.content(&header, false),
            "// header\n\npackage own\n\nconst (\nA_B = \"/a/B\"\nA_LongerName = \"/a/LongerName\"\n)\n\n\
             const (\n)\n\ntype T struct {\ntransport x.Transport\noptions []x.CallOption\n}\n\
             var _ context.Context\n\n"
        );
    }
}
