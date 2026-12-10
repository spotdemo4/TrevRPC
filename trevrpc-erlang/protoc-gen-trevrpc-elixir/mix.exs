# Lets `mix escript.install hex <package>` build this protoc plugin's escript,
# which `trevrpc generate` runs. rebar3 builds and publishes the package from
# rebar.config and src/<app>.app.src, which this reads the application, its
# version and its dependencies from, so that it never disagrees with them:
# protoc-gen-trevrpc-elixir's mix.exs is a copy of this one, which the
# trevrpc-erlang-mix check holds it to.
[app_src] = Path.wildcard(Path.join(__DIR__, "src/*.app.src"))
{:ok, [{:application, app, properties}]} = :file.consult(app_src)
{:ok, config} = :file.consult(Path.join(__DIR__, "rebar.config"))
version = to_string(Keyword.fetch!(properties, :vsn))

deps =
  for dep <- Keyword.get(config, :deps, []) do
    case dep do
      # Another of the plugins, which rebar3 takes from _checkouts in the
      # repository, at this one's version. flake-release requires it from Hex
      # in the rebar.config it publishes.
      name when is_atom(name) -> {name, version}
      # gpb's rebar3 build compiles its descriptor modules into its source
      # directory, where Mix doesn't look for them; its Makefile builds them
      # with the rest.
      {:gpb, requirement} -> {:gpb, to_string(requirement), manager: :make}
      {name, requirement} -> {name, to_string(requirement)}
    end
  end

defmodule Module.concat(Macro.camelize(to_string(app)), MixProject) do
  use Mix.Project

  @app app
  @version version
  @deps deps

  def project do
    [
      app: @app,
      version: @version,
      language: :erlang,
      deps: @deps,
      # protoc-gen-trevrpc-<language>, the name protoc and trevrpc run it by.
      escript: [
        main_module: @app,
        name: String.replace(to_string(@app), "_", "-")
      ]
    ]
  end
end
