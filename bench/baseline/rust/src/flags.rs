//! Go-style flags, as the other baselines take them: `--name value` or `--name=value`, with one or
//! two dashes. Every flag takes a value.

use std::collections::HashMap;
use std::str::FromStr;

use crate::BoxError;

pub struct Flags {
    values: HashMap<String, String>,
}

impl Flags {
    /// Parses `args`, which may only set the flags in `known`.
    pub fn parse(args: &[String], known: &[&str]) -> Result<Self, BoxError> {
        let mut values = HashMap::new();
        let mut args = args.iter();
        while let Some(arg) = args.next() {
            let Some(flag) = arg.strip_prefix("--").or_else(|| arg.strip_prefix('-')) else {
                return Err(format!("unexpected argument {arg:?}").into());
            };
            let (name, value) = match flag.split_once('=') {
                Some((name, value)) => (name, value.to_owned()),
                None => (
                    flag,
                    args.next()
                        .ok_or_else(|| format!("flag needs an argument: -{flag}"))?
                        .clone(),
                ),
            };
            if !known.contains(&name) {
                return Err(format!("flag provided but not defined: -{name}").into());
            }
            values.insert(name.to_owned(), value);
        }
        Ok(Self { values })
    }

    pub fn string(&self, name: &str, default: &str) -> String {
        self.values
            .get(name)
            .map_or_else(|| default.to_owned(), Clone::clone)
    }

    pub fn number<T: FromStr>(&self, name: &str, default: T) -> Result<T, BoxError> {
        self.values.get(name).map_or(Ok(default), |value| {
            value
                .parse()
                .map_err(|_| format!("invalid value {value:?} for flag -{name}").into())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::Flags;

    fn args(args: &[&str]) -> Vec<String> {
        args.iter().map(|&arg| arg.to_owned()).collect()
    }

    #[test]
    fn takes_both_spellings() {
        let flags = Flags::parse(
            &args(&["--size", "64", "-scenario=bidi"]),
            &["size", "scenario"],
        )
        .unwrap();
        assert_eq!(flags.number("size", 0_usize).unwrap(), 64);
        assert_eq!(flags.string("scenario", ""), "bidi");
        assert_eq!(flags.string("other", "default"), "default");
    }

    #[test]
    fn refuses_unknown_flags_and_arguments() {
        assert!(Flags::parse(&args(&["--nope", "1"]), &["size"]).is_err());
        assert!(Flags::parse(&args(&["stray"]), &["size"]).is_err());
        assert!(Flags::parse(&args(&["--size"]), &["size"]).is_err());
        let flags = Flags::parse(&args(&["--size", "x"]), &["size"]).unwrap();
        assert!(flags.number("size", 0_usize).is_err());
    }
}
