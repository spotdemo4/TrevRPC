//// The Gleam binding: its configuration, its errors, and a manager that
//// has no certificate yet. gleeunit also runs the Erlang tests in test/,
//// the Pebble one included.

import autocert/manager
import gleam/option.{None, Some}
import gleeunit
import gleeunit/should

pub fn main() -> Nil {
  gleeunit.main()
}

/// A directory nothing listens at, so that managers order nothing.
const nowhere = "https://127.0.0.1:9/directory"

pub fn config_test() {
  let config = manager.config(["a.test"])
  config.directory |> should.equal(manager.lets_encrypt)
  config.renew_before |> should.equal(30 * 86_400)
  config.accept_tos |> should.equal(False)
  config.cache_dir |> should.equal(None)
}

pub fn start_errors_test() {
  manager.start(manager.config(["a.test"]))
  |> should.equal(Error("{invalid_option,accept_tos}"))
  manager.start(manager.Config(..manager.config([]), accept_tos: True))
  |> should.equal(Error("{invalid_option,domains}"))
  manager.start(
    manager.Config(
      ..manager.config(["a.test"]),
      accept_tos: True,
      directory_ca_file: Some("/nonexistent/ca.pem"),
    ),
  )
  |> should.equal(Error("{enoent,<<\"/nonexistent/ca.pem\">>}"))
}

pub fn no_certificate_yet_test() {
  let assert Ok(m) =
    manager.start(
      manager.Config(
        ..manager.config(["a.test"]),
        directory: nowhere,
        accept_tos: True,
      ),
    )
  manager.certificate(m, Some("a.test"), False) |> should.equal(Error(Nil))
  manager.certificate(m, Some("a.test"), True) |> should.equal(Error(Nil))
  manager.certificate(m, Some("b.test"), False) |> should.equal(Error(Nil))
  manager.stop(m)
  // A manager that stopped answers with errors.
  manager.certificate(m, Some("a.test"), False) |> should.equal(Error(Nil))
  manager.stop(m)
}
