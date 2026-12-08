//! The errors the Erlang family of generators share, as `trevrpc_gen_errors` has them.

/// Fails naming the first two things that need the same generated name, a module or a file, as
/// `what` says. `names` are `(name, thing)`, each thing described as the message names it.
///
/// # Errors
///
/// The first pair, in the order of `names`, of two things with the same name, the lesser thing
/// first.
pub fn distinct(names: &[(String, String)], what: &str) -> Result<(), String> {
    for (name, first) in names {
        for (other, second) in names {
            if other == name && first < second {
                return Err(format!("{first} and {second} both require {what} {name}"));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_first_collision_is_reported_lesser_thing_first() {
        let names = [
            ("a".to_owned(), "z".to_owned()),
            ("b".to_owned(), "y".to_owned()),
            ("a".to_owned(), "x".to_owned()),
        ];
        assert_eq!(
            distinct(&names, "module"),
            Err("x and z both require module a".to_owned())
        );
        assert_eq!(distinct(&names[..2], "module"), Ok(()));
    }
}
