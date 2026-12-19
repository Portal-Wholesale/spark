# SPDX-FileCopyrightText: 2022 spark contributors <https://github.com/ash-project/spark/graphs/contributors>
#
# SPDX-License-Identifier: MIT

defmodule Spark.Dsl do
  @using_schema [
    single_extension_kinds: [
      type: {:list, :atom},
      default: [],
      doc:
        "The extension kinds that are allowed to have a single value. For example: `[:data_layer]`"
    ],
    many_extension_kinds: [
      type: {:list, :atom},
      default: [],
      doc:
        "The extension kinds that can have multiple values. e.g `[notifiers: [Notifier1, Notifier2]]`"
    ],
    untyped_extensions?: [
      type: :boolean,
      default: true,
      doc: "Whether or not to support an `extensions` key which contains untyped extensions"
    ],
    extension_kind_types: [
      type: :keyword_list,
      default: [],
      doc:
        "A keyword list of extension kinds and their types, e.g `[authorizers: {:list, {:behaviour, Ash.Authorizer}}]`"
    ],
    extension_kind_docs: [
      type: :keyword_list,
      default: [],
      doc:
        "A keyword list of extension kinds and a short documentation snippet to be used when autocompleting that option"
    ],
    default_extensions: [
      type: :keyword_list,
      default: [],
      doc: """
      The extensions that are included by default. e.g `[data_layer: Default, notifiers: [Notifier1]]`
      Default values for single extension kinds are overwritten if specified by the implementor, while many extension
      kinds are appended to if specified by the implementor.
      """
    ],
    opt_schema: [
      type: :keyword_list,
      default: [],
      doc: """
      A schema for additional options to accept when calling `use YourSpark`
      """
    ],
    opts_to_document: [
      type: {:or, [{:literal, :all}, {:list, :atom}]},
      default: :all,
      doc: """
      A list of `t:atom/0` or `:all`. Spark automatically detects options and documents them in `@moduledoc`.
      You can instruct Spark to use only a subset of options, e.g. `opts_to_document: [:fragments]`.
      """
    ]
  ]

  @type entity :: %Spark.Dsl.Entity{}

  @type section :: %Spark.Dsl.Section{}

  @moduledoc """
  The primary entry point for defining a DSL.

  To define a DSL, add `use Spark.Dsl, ...options`. The options supported with `use Spark.Dsl` are:

  #{Spark.Options.docs(@using_schema)}

  See the callbacks defined in this module to augment the behavior/compilation of the module getting a Dsl.

  ## Schemas/Data Types

  For more information, see `Spark.Options`.

  ## Large persisted state

  A DSL module's persisted state (see `Spark.Dsl.Transformer.persist/3`) is
  normally compiled into the module as a literal returned by `persisted/0`.
  Compile time and compiler memory grow with the size of that literal, so a
  persister that stores a very large term (for example an application-wide
  manifest) can make one module take minutes and gigabytes to compile.

  When the persisted state is larger than a threshold, measured with
  `:erlang.external_size/1`, Spark stores it in the module's attributes chunk
  instead, as a compressed table of its unique subterms: equal lists, tuples,
  maps, binaries and floats are stored once, and maps with the same keys store
  those keys once. Persisted state is typically highly repetitive, so this
  keeps the `.beam` file and the loaded module's memory small. It is rebuilt on
  first access, with equal subterms shared, and cached in `:persistent_term`, so
  `persisted/0`, `persisted/2`, `fetch_persisted/1` and
  `Spark.Dsl.Extension.get_persisted/3` return the same values as before, and
  the cached value takes the term's shared size rather than its flattened size.
  The first access pays the rebuild; later accesses do not copy the value.

  The table's format is versioned. A module compiled by a version of Spark
  that stored it differently raises on first access and must be recompiled.

  The threshold defaults to 1,000,000 bytes. It only changes how the state is
  stored, never what is returned, and is read when a DSL module compiles:

  ```elixir
  # config/config.exs
  config :spark, :persisted_attribute_threshold, 1_000_000

  # always compile persisted state into `persisted/0`
  config :spark, :persisted_attribute_threshold, :infinity
  ```

  Tools that strip `.beam` files must keep the `Attr` chunk for modules that
  use this storage. `mix release` keeps it; `:beam_lib.strip/1` does not.
  """

  @type opts :: keyword()
  @type t :: map()

  @doc """
  Validate/add options. Those options will be passed to `handle_opts` and `handle_before_compile`
  """
  @callback init(opts) :: {:ok, opts} | {:error, String.t() | term}

  @doc """
  Validate/add options. Those options will be passed to `handle_opts` and `handle_before_compile`
  """
  @callback explain(t(), opts) :: String.t() | nil

  @doc """
  Handle options in the context of the module. Must return a `quote` block.

  If you want to persist anything in the DSL persistence layer,
  use `@persist {:key, value}`. It can be called multiple times to
  persist multiple times.
  """
  @callback handle_opts(keyword()) :: Macro.t()

  @doc """
  A callback that is called in the `after_verify` hook. Only runs on versions of Elixir >= 1.14.0
  """
  @callback verify(module, keyword()) :: term

  @doc """
  Handle options in the context of the module, after all extensions have been processed. Must return a `quote` block.
  """
  @callback handle_before_compile(keyword()) :: Macro.t()

  defmacro __using__(opts) do
    opts = Spark.Options.validate!(opts, @using_schema)

    their_opt_schema =
      Enum.map(opts[:single_extension_kinds], fn extension_kind ->
        {extension_kind,
         type: opts[:extension_kind_types][extension_kind] || {:behaviour, Spark.Dsl.Extension},
         default: opts[:default_extensions][extension_kind],
         doc:
           opts[:extension_kind_docs][extension_kind] ||
             "#{extension_kind} extensions to add to the `#{inspect(__MODULE__)}`"}
      end) ++
        Enum.map(opts[:many_extension_kinds], fn extension_kind ->
          {extension_kind,
           [
             type:
               opts[:extension_kind_types][extension_kind] ||
                 {:list, {:behaviour, Spark.Dsl.Extension}},
             default: [],
             doc:
               opts[:extension_kind_docs][extension_kind] ||
                 "#{extension_kind} extensions to add to the `#{inspect(__MODULE__)}`"
           ]}
        end)

    their_opt_schema =
      if opts[:untyped_extensions?] do
        Keyword.put(their_opt_schema, :extensions,
          type: {:list, {:behaviour, Spark.Dsl.Extension}},
          doc: "A list of DSL extensions to add to the `#{inspect(__MODULE__)}`"
        )
      else
        their_opt_schema
      end

    their_opt_schema =
      Keyword.merge(their_opt_schema,
        otp_app: [type: :atom, doc: "The otp_app to use for any application configurable options"],
        fragments: [
          type: {:list, :module},
          doc:
            "Fragments to include in the `#{inspect(__MODULE__)}`. See the fragments guide for more."
        ]
      )

    their_opt_schema = Keyword.merge(opts[:opt_schema] || [], their_opt_schema)
    opts_to_document = opts[:opts_to_document]

    quote bind_quoted: [
            their_opt_schema: their_opt_schema,
            opts_to_document: opts_to_document,
            parent_opts: opts,
            parent: __CALLER__.module
          ],
          location: :keep,
          generated: true do
      require Spark.Dsl.Extension
      @dialyzer {:nowarn_function, handle_opts: 1, handle_before_compile: 1}
      Module.register_attribute(__MODULE__, :spark_dsl, persist: true)
      Module.register_attribute(__MODULE__, :spark_default_extensions, persist: true)
      Module.register_attribute(__MODULE__, :spark_extension_kinds, persist: true)
      @spark_dsl true
      @spark_default_extensions parent_opts[:default_extensions]
                                |> Keyword.values()
                                |> List.flatten()
                                |> Enum.flat_map(fn module ->
                                  if function_exported?(module, :add_extensions, 0),
                                    do: [module | module.add_extensions()],
                                    else: [module]
                                end)
                                |> Enum.sort()
                                |> Enum.uniq()
      @spark_extension_kinds List.wrap(parent_opts[:many_extension_kinds]) ++
                               List.wrap(parent_opts[:single_extension_kinds])

      @behaviour Spark.Dsl

      @their_opt_schema their_opt_schema

      @doc false
      def opt_schema, do: @their_opt_schema

      schema_to_document =
        if is_list(opts_to_document) do
          Enum.filter(@their_opt_schema, fn {opt, _} -> opt in opts_to_document end)
        else
          @their_opt_schema
        end

      cond do
        @moduledoc == false or schema_to_document == [] ->
          :ok

        @moduledoc ->
          @moduledoc """
          #{@moduledoc}

          ### Options

          #{Spark.Options.docs(schema_to_document)}
          """

        true ->
          @moduledoc """
          ### Options

          #{Spark.Options.docs(schema_to_document)}
          """
      end

      @doc false
      def init(opts), do: {:ok, opts}

      @doc false
      def explain(_, _), do: nil

      @doc false
      def verify(_, _), do: :ok

      @doc false
      def default_extensions, do: @spark_default_extensions
      @doc false
      def default_extension_kinds, do: List.wrap(unquote(parent_opts[:default_extensions]))
      @doc false
      def many_extension_kinds, do: List.wrap(unquote(parent_opts[:many_extension_kinds]))
      @doc false
      def single_extension_kinds, do: List.wrap(unquote(parent_opts[:single_extension_kinds]))

      @doc false
      def handle_opts(opts) do
        quote do
        end
      end

      @doc false
      def handle_before_compile(opts) do
        quote do
        end
      end

      defmacro __using__(opts) do
        opts =
          if Macro.quoted_literal?(opts) do
            opts
          else
            []
          end

        parent = unquote(parent)
        parent_opts = unquote(parent_opts)
        their_opt_schema = unquote(their_opt_schema)
        require Spark.Dsl.Extension

        fragments =
          if Keyword.keyword?(opts) do
            opts[:fragments]
            |> List.wrap()
            |> Enum.map(&Spark.Dsl.Extension.do_expand(&1, __CALLER__))
          else
            []
          end

        {opts, extensions} =
          parent_opts[:default_extensions]
          |> Enum.reduce(opts, fn {key, defaults}, opts ->
            Keyword.update(opts, key, defaults, fn current_value ->
              cond do
                key in parent_opts[:single_extension_kinds] ->
                  fragments_set =
                    Enum.filter(fragments, fn fragment ->
                      fragment.opts()
                      |> Spark.Dsl.expand_modules(parent_opts, __CALLER__)
                      |> elem(0)
                      |> Keyword.get(key)
                    end)

                  cond do
                    current_value && !Enum.empty?(fragments_set) ->
                      raise "#{key} is being set as an option, but is also set in fragments: #{Enum.map_join(fragments_set, ", ", &inspect/1)}"

                    Enum.count(fragments_set) > 1 ->
                      raise "#{key} is being set by multiple fragments: #{Enum.map_join(fragments_set, ", ", &inspect/1)}"

                    true ->
                      current_value || List.first(fragments_set) || defaults
                  end

                key in parent_opts[:many_extension_kinds] || key == :extensions ->
                  List.wrap(current_value) ++ List.wrap(defaults)

                true ->
                  current_value
              end
            end)
          end)
          |> Spark.Dsl.expand_modules(parent_opts, __CALLER__)

        fragment_extensions = Enum.flat_map(fragments, & &1.extensions())

        opts =
          Enum.reduce(fragments, opts, fn fragment, opts ->
            fragment.opts()
            |> Spark.Dsl.expand_modules(parent_opts, __CALLER__)
            |> elem(0)
            |> Enum.reduce(opts, fn {key, value}, opts ->
              cond do
                key in parent_opts[:single_extension_kinds] ->
                  Keyword.put(opts, key, value)

                key in parent_opts[:many_extension_kinds] ->
                  Keyword.update(opts, key, value, fn current_extensions ->
                    Enum.uniq(current_extensions ++ List.wrap(value))
                  end)

                true ->
                  opts
              end
            end)
          end)

        extensions =
          extensions
          |> Enum.concat(fragment_extensions)
          |> Enum.flat_map(&[&1 | &1.add_extensions()])
          |> Enum.uniq()

        if :elixir_module.mode(__CALLER__.module) == :all do
          Module.put_attribute(__CALLER__.module, :extensions, extensions)
        end

        body =
          quote generated: true, location: :keep do
            Module.register_attribute(__MODULE__, :extensions, persist: true)
            @extensions unquote(extensions)

            opts =
              unquote(
                opts
                |> Keyword.take([:extensions] ++ @spark_extension_kinds)
                |> Keyword.merge(
                  opts
                  |> Keyword.drop([:extensions] ++ @spark_extension_kinds)
                  |> Spark.Dsl.Extension.expand_alias_no_require(__CALLER__)
                )
              )
              |> Spark.Options.validate!(unquote(their_opt_schema))
              |> unquote(__MODULE__).init()
              |> Spark.Dsl.unwrap()

            parent = unquote(parent)
            parent_opts = unquote(parent_opts)
            their_opt_schema = unquote(their_opt_schema)

            @their_opt_schema their_opt_schema

            @_spark_dsl_opts opts

            # TODO: stop setting `@opts` in the next major release. Downstream DSLs read it from
            # injected code. An `@opts` that another library set first stays intact.
            unless Module.has_attribute?(__MODULE__, :opts) do
              Module.put_attribute(__MODULE__, :opts, opts)
            end

            @before_compile Spark.Dsl

            Module.register_attribute(__MODULE__, :spark_is, persist: true)

            @spark_is parent
            @spark_parent parent

            @doc false
            def spark_is, do: @spark_is

            Module.register_attribute(__MODULE__, :persist, accumulate: true)

            opts
            |> @spark_parent.handle_opts()
            |> Code.eval_quoted([], __ENV__)

            if opts[:otp_app] do
              @persist {:otp_app, opts[:otp_app]}
            end

            @persist {:module, __MODULE__}
            @persist {:file, __ENV__.file}

            for single_extension_kind <- parent_opts[:single_extension_kinds] do
              @persist {single_extension_kind, opts[single_extension_kind]}
              Module.put_attribute(__MODULE__, single_extension_kind, opts[single_extension_kind])
            end

            for many_extension_kind <- parent_opts[:many_extension_kinds] do
              @persist {many_extension_kind, opts[many_extension_kind] || []}
              Module.put_attribute(
                __MODULE__,
                many_extension_kind,
                opts[many_extension_kind] || []
              )
            end
          end

        preparations = Spark.Dsl.Extension.prepare(extensions)
        [body | preparations]
      end

      defoverridable init: 1,
                     handle_opts: 1,
                     handle_before_compile: 1,
                     explain: 2,
                     __using__: 1,
                     verify: 2
    end
  end

  @doc false
  def unwrap({:ok, value}), do: value
  def unwrap({:error, error}), do: raise(error)

  @doc false
  def expand_modules(opts, their_opt_schema, env) do
    Enum.reduce(opts, {[], []}, fn {key, value}, {opts, extensions} ->
      cond do
        key in their_opt_schema[:single_extension_kinds] ->
          mod = Macro.expand(value, env)

          extensions =
            if mod != :embedded && Spark.implements_behaviour?(mod, Spark.Dsl.Extension) do
              [mod | extensions]
            else
              extensions
            end

          {Keyword.put(opts, key, mod), extensions}

        key in their_opt_schema[:many_extension_kinds] || key == :extensions ->
          mods =
            value
            |> List.wrap()
            |> Enum.map(&Macro.expand(&1, env))

          extensions =
            extensions ++
              Enum.filter(mods, &Spark.implements_behaviour?(&1, Spark.Dsl.Extension))

          {Keyword.put(opts, key, mods), extensions}

        true ->
          {Keyword.put(opts, key, value), extensions}
      end
    end)
  end

  defmacro __before_compile__(env) do
    parent = Module.get_attribute(env.module, :spark_parent)
    opts = Module.get_attribute(env.module, :_spark_dsl_opts)
    parent_code = parent.handle_before_compile(opts)

    # `@after_verify` can run in a checker process that cannot see this
    # process's dictionary, so capture the collector now. Charlist because
    # Elixir warns on a pid literal.
    captured_collector =
      case Process.get({Spark.Dsl, :test_collector}) do
        pid when is_pid(pid) -> :erlang.pid_to_list(pid)
        _ -> nil
      end

    verify_code =
      quote generated: true do
        @after_verify {__MODULE__, :__verify_spark_dsl__}

        @doc false
        def __verify_spark_dsl__(module) do
          Spark.Dsl.__verify_spark_dsl__(
            unquote(parent),
            module,
            @_spark_dsl_opts,
            @extensions,
            __ENV__,
            unquote(captured_collector)
          )
        end
      end

    code =
      quote generated: true,
            bind_quoted: [dsl: __MODULE__, parent: parent, fragments: opts[:fragments]] do
        require Spark.Dsl.Extension

        for extension <- @extensions do
          for section <- extension.sections() do
            if section.top_level? do
              current_config =
                Process.get(
                  {__MODULE__, :spark, [section.name]},
                  Spark.Dsl.Extension.default_section_config()
                )

              opts =
                case Spark.Options.validate(
                       current_config.opts,
                       Map.get(section, :schema, [])
                     ) do
                  {:ok, opts} ->
                    opts

                  {:error, error} ->
                    raise Spark.Error.DslError,
                      module: __MODULE__,
                      message: error,
                      path: [section.name],
                      location: current_config.section_anno
                end

              Process.put(
                {__MODULE__, :spark, [section.name]},
                %{current_config | entities: current_config.entities, opts: opts}
              )
            end
          end
        end

        Module.register_attribute(__MODULE__, :spark_is, persist: true)
        Module.put_attribute(__MODULE__, :spark_is, @spark_is)

        Spark.Dsl.Extension.set_state(@persist, fragments)

        for {block, bindings} <- Enum.reverse(@spark_dsl_config[:eval] || []) do
          Code.eval_quoted(block, bindings, __ENV__)
        end

        # remove
        def __spark_placeholder__, do: nil

        @doc false
        for {path, %{entities: entities}} <- @spark_dsl_config do
          def entities(unquote(path)),
            do: Spark.Dsl.opaque(unquote(Macro.escape(entities || [])))
        end

        def entities(_), do: []

        @doc false
        for {path, %{opts: opts}} <- @spark_dsl_config, is_list(path) do
          for {key, value} <- opts do
            def fetch_opt(unquote(path), unquote(key)) do
              {:ok, unquote(Macro.escape(value))}
            end
          end
        end

        def fetch_opt(_, _), do: :error

        @dialyzer {:nowarn_function, section_anno: 1, opt_anno: 2}

        @doc false
        @spec section_anno(list(atom)) :: :erl_anno.anno() | nil
        for {path, %{section_anno: section_anno}} <- @spark_dsl_config,
            is_list(path),
            not is_nil(section_anno) do
          def section_anno(unquote(path)) do
            unquote(Macro.escape(section_anno))
          end
        end

        def section_anno(_), do: nil

        @doc false
        @spec opt_anno(list(atom), atom) :: :erl_anno.anno() | nil
        for {path, %{opts_anno: opts_anno}} <- @spark_dsl_config,
            is_list(path),
            is_list(opts_anno) do
          for {key, anno} <- opts_anno do
            def opt_anno(unquote(path), unquote(key)) do
              unquote(Macro.escape(anno))
            end
          end
        end

        def opt_anno(_, _), do: nil

        @doc false
        @spec opts_anno(list(atom)) :: Keyword.t()
        for {path, %{opts_anno: opts_anno}} <- @spark_dsl_config,
            is_list(path),
            is_list(opts_anno) do
          def opts_anno(unquote(path)) do
            unquote(Macro.escape(opts_anno))
          end
        end

        def opts_anno(_), do: []

        for {path, %{opts: opts}} <- @spark_dsl_config, is_list(path) do
          def section_opts(unquote(path)) do
            unquote(Macro.escape(opts))
          end
        end

        @doc false
        def section_opts(_) do
          []
        end

        @spark_dsl_config @spark_dsl_config
                          |> Map.delete(:eval)
                          |> Map.update!(:persist, &Map.drop(&1, [:env]))

        @persisted @spark_dsl_config[:persist]

        @doc false
        def persisted(key, value), do: persisted() |> Map.get(key, value)

        @doc false
        def fetch_persisted(key), do: Map.fetch(persisted(), key)

        persisted_keys =
          {:persist,
           quote do
             persisted()
           end}

        section_keys =
          for {path, _} <- @spark_dsl_config, is_list(path) do
            {Macro.escape(path),
             quote do
               %{
                 section_anno: section_anno(unquote(path)),
                 entities: entities(unquote(path)),
                 opts: section_opts(unquote(path)),
                 opts_anno: opts_anno(unquote(path))
               }
             end}
          end

        @spark_dsl_config_quoted {:%{}, [], [persisted_keys | section_keys]}
        @persisted_quoted persisted_keys

        @doc false
        def spark_dsl_config do
          unquote(@spark_dsl_config_quoted)
        end

        if Spark.Dsl.__persist_as_attribute__?(@persisted) do
          # Large persisted state is stored in the module's attributes chunk
          # instead of being compiled into `persisted/0` as a literal. See
          # "Large persisted state" in the `Spark.Dsl` docs.
          Module.register_attribute(__MODULE__, :spark_persisted, persist: true)
          @spark_persisted Spark.Dsl.__encode_persisted__(@persisted)
          @spark_persisted_token Spark.Dsl.__persisted_token__(@spark_persisted)

          @doc false
          def persisted do
            Spark.Dsl.__persisted_from_attribute__(__MODULE__, @spark_persisted_token)
          end
        else
          @doc false
          def persisted do
            Spark.Dsl.opaque(@persisted)
          end
        end

        cond do
          @moduledoc == false ->
            :ok

          @moduledoc ->
            @moduledoc """
            #{@moduledoc}

            #{Spark.Dsl.Extension.explain(parent, @_spark_dsl_opts, @extensions, @spark_dsl_config)}
            """

          true ->
            @moduledoc Spark.Dsl.Extension.explain(
                         parent,
                         @_spark_dsl_opts,
                         @extensions,
                         @spark_dsl_config
                       )
        end
      end

    [code, parent_code, verify_code]
  end

  @doc false
  # Identity function used to wrap the large DSL literals returned by generated
  # accessors. The type checker infers its return as `dynamic()`, so the literal's
  # full type isn't stored in the signature of the accessor (or of every function
  # that returns its result), which would otherwise bloat compiled modules.
  def opaque(value), do: value

  @default_persisted_attribute_threshold 1_000_000

  @doc false
  # Whether a DSL module's persisted state is large enough to be stored in the
  # module's attributes chunk rather than compiled into `persisted/0`.
  def __persist_as_attribute__?(persisted) do
    case persisted_attribute_threshold() do
      :infinity -> false
      threshold -> :erlang.external_size(persisted) > threshold
    end
  end

  defp persisted_attribute_threshold do
    case Application.get_env(
           :spark,
           :persisted_attribute_threshold,
           @default_persisted_attribute_threshold
         ) do
      threshold when (is_integer(threshold) and threshold >= 0) or threshold == :infinity ->
        threshold

      other ->
        raise ArgumentError,
              "expected `config :spark, :persisted_attribute_threshold` to be a " <>
                "non-negative integer (bytes) or `:infinity`, got: #{inspect(other)}"
    end
  end

  @doc false
  # Identifies one version of a module's persisted state, so a value cached for
  # an earlier version of a recompiled module is never served.
  def __persisted_token__(encoded) when is_binary(encoded) do
    :erlang.md5(encoded)
  end

  # The attributes chunk holds a node table rather than the term itself: the
  # external term format has no sharing, so a term in which equal subterms are
  # shared (as persisted state typically is) would be stored, and decoded, at
  # its flattened size. Bump the version whenever the table's layout changes.
  @persisted_format_version 1
  @persisted_format_header <<"SPARK_PERSISTED", @persisted_format_version>>

  @doc false
  # Encodes persisted state as a table of its unique subterms. Every list,
  # tuple, map, bitstring and float is a node, stored once and referred to by
  # its index, so equal subterms are encoded once and rebuilt shared.
  #
  # Children are encoded as:
  #
  #   * a non-negative integer - the index of an earlier node
  #   * `{integer}` - that integer (tuples are always nodes, so this is
  #     unambiguous)
  #   * anything else (atoms, `[]`, pids, ports, references and funs) - itself
  #
  # Nodes are listed in build order, so a node's children precede it.
  #
  # At compile time the state is read from a module attribute, which copies it
  # onto the caller's heap with no sharing (hundreds of MB for a large
  # manifest). Walking it in place allocates, and the first garbage collection
  # then copies the whole term to a new heap. So the caller only converts it to
  # the external term format, which is stored off-heap, and a separate process
  # builds the table from that binary while the caller's heap stays untouched.
  # Its larger initial heap saves it most garbage collections.
  def __encode_persisted__(persisted) do
    external = :erlang.term_to_binary(persisted)

    {pid, ref} =
      :erlang.spawn_opt(
        fn -> exit({:shutdown, {:encoded, encode_external(external)}}) end,
        [:monitor, min_heap_size: 1_000_000]
      )

    receive do
      {:DOWN, ^ref, :process, ^pid, {:shutdown, {:encoded, encoded}}} -> encoded
      {:DOWN, ^ref, :process, ^pid, reason} -> exit(reason)
    end
  end

  defp encode_external(<<131, rest::binary>> = external) do
    {ids, _count, _nodes} = state = new_table()

    try do
      {root, <<>>, state} = encode_external(rest, state)
      encode_table(root, state)
    catch
      # An encoding the walker does not know: walk the decoded term instead.
      :unsupported ->
        :ets.delete(ids)
        {root, state} = encode_persisted(:erlang.binary_to_term(external), new_table())
        encode_table(root, state)
    end
  end

  # The node ids by key (in ETS, so that the worker's heap stays small), the
  # node count and the nodes in reverse order.
  defp new_table, do: {:ets.new(__MODULE__, [:set, :private]), 0, []}

  defp encode_table(root, {_ids, _count, nodes}) do
    @persisted_format_header <>
      :erlang.term_to_binary({root, :lists.reverse(nodes)}, compressed: 6)
  end

  defp encode_persisted([_ | _] = list, state) do
    case encode_list(list, [], state) do
      {children, [], state} -> intern({:list, children}, state)
      {children, tail, state} -> intern({:improper_list, children, tail}, state)
    end
  end

  defp encode_persisted(tuple, state) when is_tuple(tuple) do
    {children, [], state} = encode_list(Tuple.to_list(tuple), [], state)
    intern({:tuple, children}, state)
  end

  # A map refers to a separate node for its keys, so maps with the same keys
  # (such as structs of one type) store them once and, when rebuilt, share one
  # keys tuple. Pairs are sorted by encoded key: equal maps with more than 32
  # keys may iterate in different orders.
  defp encode_persisted(map, state) when is_map(map) do
    {pairs, state} =
      :maps.fold(
        fn key, value, {pairs, state} ->
          {key, state} = encode_persisted(key, state)
          {value, state} = encode_persisted(value, state)
          {[{key, value} | pairs], state}
        end,
        {[], state},
        map
      )

    intern_map(pairs, state)
  end

  defp encode_persisted(bitstring, state) when is_bitstring(bitstring) do
    intern({:bitstring, bitstring}, state)
  end

  # Interned by bit pattern: `0.0` and `-0.0` match as map keys before OTP 27.
  defp encode_persisted(float, state) when is_float(float) do
    intern({:float, float}, {:float, <<float::float>>}, state)
  end

  defp encode_persisted(integer, state) when is_integer(integer), do: {{integer}, state}
  defp encode_persisted(leaf, state), do: {leaf, state}

  defp encode_list([head | tail], children, state) do
    {child, state} = encode_persisted(head, state)
    encode_list(tail, [child | children], state)
  end

  defp encode_list([], children, state), do: {:lists.reverse(children), [], state}

  defp encode_list(tail, children, state) do
    {tail, state} = encode_persisted(tail, state)
    {:lists.reverse(children), tail, state}
  end

  # The same table built from the external term format of the term. Returns the
  # child, the rest of the binary and the state, and throws `:unsupported` for
  # an encoding it does not know.
  defp encode_external(<<97, integer, rest::binary>>, state), do: {{integer}, rest, state}

  defp encode_external(<<98, integer::signed-32, rest::binary>>, state),
    do: {{integer}, rest, state}

  defp encode_external(<<110, size, sign, digits::binary-size(size), rest::binary>>, state),
    do: {{external_big(sign, digits)}, rest, state}

  defp encode_external(<<111, size::32, sign, digits::binary-size(size), rest::binary>>, state),
    do: {{external_big(sign, digits)}, rest, state}

  defp encode_external(<<70, bits::binary-size(8), rest::binary>>, state) do
    <<float::float>> = bits
    {id, state} = intern({:float, float}, {:float, bits}, state)
    {id, rest, state}
  end

  defp encode_external(<<118, size::16, name::binary-size(size), rest::binary>>, state),
    do: {external_atom(name), rest, state}

  defp encode_external(<<119, size, name::binary-size(size), rest::binary>>, state),
    do: {external_atom(name), rest, state}

  defp encode_external(<<100, size::16, name::binary-size(size), rest::binary>>, state),
    do: {:erlang.binary_to_atom(name, :latin1), rest, state}

  defp encode_external(<<115, size, name::binary-size(size), rest::binary>>, state),
    do: {:erlang.binary_to_atom(name, :latin1), rest, state}

  defp encode_external(<<109, size::32, binary::binary-size(size), rest::binary>>, state) do
    {id, state} = intern({:bitstring, binary}, state)
    {id, rest, state}
  end

  # The last byte holds `bits` bits, in its high end.
  defp encode_external(<<77, size::32, bits, bytes::binary-size(size), rest::binary>>, state) do
    {whole, <<last>>} = :erlang.split_binary(bytes, size - 1)
    bitstring = <<whole::binary, Bitwise.bsr(last, 8 - bits)::size(bits)>>
    {id, state} = intern({:bitstring, bitstring}, state)
    {id, rest, state}
  end

  defp encode_external(<<106, rest::binary>>, state), do: {[], rest, state}

  # A list of bytes.
  defp encode_external(<<107, size::16, bytes::binary-size(size), rest::binary>>, state) do
    {id, state} = intern({:list, for(<<byte <- bytes>>, do: {byte})}, state)
    {id, rest, state}
  end

  defp encode_external(<<108, length::32, rest::binary>>, state) do
    {children, rest, state} = encode_external_children(length, rest, [], state)
    {tail, rest, state} = encode_external(rest, state)

    {id, state} =
      case tail do
        [] -> intern({:list, children}, state)
        tail -> intern({:improper_list, children, tail}, state)
      end

    {id, rest, state}
  end

  defp encode_external(<<104, arity, rest::binary>>, state),
    do: encode_external_tuple(arity, rest, state)

  defp encode_external(<<105, arity::32, rest::binary>>, state),
    do: encode_external_tuple(arity, rest, state)

  defp encode_external(<<116, size::32, rest::binary>>, state) do
    {pairs, rest, state} = encode_external_pairs(size, rest, [], state)
    {id, state} = intern_map(pairs, state)
    {id, rest, state}
  end

  # Pids, ports, references and funs are kept as they are.
  defp encode_external(<<tag, _::binary>> = external, state)
       when tag in [88, 89, 90, 112, 113, 120] do
    {leaf, rest} = :erlang.split_binary(external, external_leaf_size(external))
    {:erlang.binary_to_term(<<131, leaf::binary>>), rest, state}
  end

  defp encode_external(_external, _state), do: throw(:unsupported)

  defp encode_external_children(0, rest, children, state),
    do: {:lists.reverse(children), rest, state}

  defp encode_external_children(count, external, children, state) do
    {child, rest, state} = encode_external(external, state)
    encode_external_children(count - 1, rest, [child | children], state)
  end

  defp encode_external_tuple(arity, external, state) do
    {children, rest, state} = encode_external_children(arity, external, [], state)
    {id, state} = intern({:tuple, children}, state)
    {id, rest, state}
  end

  defp encode_external_pairs(0, rest, pairs, state), do: {pairs, rest, state}

  defp encode_external_pairs(count, external, pairs, state) do
    {key, rest, state} = encode_external(external, state)
    {value, rest, state} = encode_external(rest, state)
    encode_external_pairs(count - 1, rest, [{key, value} | pairs], state)
  end

  # Atoms are most of the leaves, and looking one up by name is the walker's
  # most expensive step, so the worker caches them in its process dictionary.
  defp external_atom(name) do
    case Process.get(name) do
      nil ->
        atom = :erlang.binary_to_atom(name, :utf8)
        Process.put(name, atom)
        atom

      atom ->
        atom
    end
  end

  defp external_big(sign, digits) do
    integer = :binary.decode_unsigned(digits, :little)
    if sign == 0, do: integer, else: -integer
  end

  # 1 (tag) + node atom + id/serial/creation fields.
  defp external_leaf_size(<<88, rest::binary>>), do: 1 + external_atom_size(rest) + 12
  defp external_leaf_size(<<89, rest::binary>>), do: 1 + external_atom_size(rest) + 8
  defp external_leaf_size(<<120, rest::binary>>), do: 1 + external_atom_size(rest) + 12

  defp external_leaf_size(<<90, ids::16, rest::binary>>),
    do: 3 + external_atom_size(rest) + 4 + 4 * ids

  defp external_leaf_size(<<112, size::32, _::binary>>), do: 1 + size

  # Module and function atoms, then the arity as a small integer.
  defp external_leaf_size(<<113, rest::binary>>) do
    {module, rest} = :erlang.split_binary(rest, external_atom_size(rest))
    1 + byte_size(module) + external_atom_size(rest) + 2
  end

  defp external_atom_size(<<tag, size::16, _::binary>>) when tag in [100, 118], do: 3 + size
  defp external_atom_size(<<tag, size, _::binary>>) when tag in [115, 119], do: 2 + size
  defp external_atom_size(_external), do: throw(:unsupported)

  defp intern_map(pairs, state) do
    {keys, values} = pairs |> :lists.sort() |> :lists.unzip()
    {keys, state} = intern({:map_keys, keys}, state)
    intern({:map, keys, values}, state)
  end

  defp intern(node, state), do: intern(node, node, state)

  defp intern(node, key, {ids, count, nodes} = state) do
    if :ets.insert_new(ids, {key, count}) do
      {count, {ids, count + 1, [node | nodes]}}
    else
      {:ets.lookup_element(ids, key, 2), state}
    end
  end

  # Rebuilds each node once, so equal subterms are shared in the result.
  defp decode_persisted!(module, <<@persisted_format_header, payload::binary>>) do
    {root, nodes} = :erlang.binary_to_term(payload)

    {built, _count} =
      Enum.reduce(nodes, {%{}, 0}, fn node, {built, id} ->
        {Map.put(built, id, decode_node(node, built)), id + 1}
      end)

    decode_child(root, built)
  catch
    # Named here rather than by a `KeyError`, whose message would inspect
    # every node built so far.
    {:missing_node, id} ->
      raise "the persisted DSL state of `#{inspect(module)}` refers to node " <>
              "#{id} before defining it, so its attributes chunk is corrupt. " <>
              "Recompile `#{inspect(module)}` (for example with `mix compile --force`)."
  end

  defp decode_persisted!(module, _encoded) do
    raise "the persisted DSL state of `#{inspect(module)}` was stored by a " <>
            "different version of Spark and cannot be read. Recompile " <>
            "`#{inspect(module)}` (for example with `mix compile --force`)."
  end

  defp decode_node({:list, children}, built) do
    Enum.map(children, &decode_child(&1, built))
  end

  defp decode_node({:improper_list, children, tail}, built) do
    List.foldr(children, decode_child(tail, built), &[decode_child(&1, built) | &2])
  end

  defp decode_node({:tuple, children}, built) do
    children |> Enum.map(&decode_child(&1, built)) |> List.to_tuple()
  end

  # A map with these keys, all set to `nil`, and the keys in encoded order.
  defp decode_node({:map_keys, keys}, built) do
    keys = Enum.map(keys, &decode_child(&1, built))
    {:maps.from_list(Enum.map(keys, &{&1, nil})), keys}
  end

  # Updating every key of a map of up to 32 keys reuses its keys tuple, so maps
  # with the same keys share it. Larger maps have no keys tuple to share.
  defp decode_node({:map, keys, values}, built) do
    {template, keys} = built_node(keys, built)
    values = Enum.map(values, &decode_child(&1, built))

    if map_size(template) > 32 do
      :maps.from_list(:lists.zip(keys, values))
    else
      update_map(keys, values, template)
    end
  end

  defp decode_node({:bitstring, bitstring}, _built), do: bitstring
  defp decode_node({:float, float}, _built), do: float

  defp update_map([key | keys], [value | values], map) do
    update_map(keys, values, :maps.update(key, value, map))
  end

  defp update_map([], [], map), do: map

  defp decode_child(id, built) when is_integer(id), do: built_node(id, built)
  defp decode_child({integer}, _built), do: integer
  defp decode_child(leaf, _built), do: leaf

  defp built_node(id, built) do
    case built do
      %{^id => node} -> node
      %{} -> throw({:missing_node, id})
    end
  end

  @doc false
  # Reads persisted state stored in the module's attributes chunk. The chunk is
  # decoded on every `module_info(:attributes)` call, so the value is decoded
  # once and kept in `:persistent_term`, which serves it without copying.
  def __persisted_from_attribute__(module, token) do
    key = {__MODULE__, :persisted, module}

    case :persistent_term.get(key, nil) do
      {^token, persisted} ->
        persisted

      _ ->
        # Serialize the first load so concurrent callers decode the value once.
        :global.trans(
          {key, self()},
          fn ->
            case :persistent_term.get(key, nil) do
              {^token, persisted} ->
                persisted

              _ ->
                load_persisted_attribute!(key, token, module)
            end
          end,
          [node()]
        )
    end
  end

  # Decodes in a short-lived process and returns the shared `:persistent_term`
  # copy. Returning the freshly decoded term instead would leave the whole value
  # on the caller's heap, and every later garbage collection of that process
  # would scan it.
  defp load_persisted_attribute!(key, token, module) do
    {pid, ref} =
      spawn_monitor(fn ->
        try do
          :persistent_term.put(key, {token, persisted_attribute!(module)})
        rescue
          exception -> exit({:shutdown, {:raise, exception, __STACKTRACE__}})
        end
      end)

    receive do
      {:DOWN, ^ref, :process, ^pid, :normal} ->
        :ok

      {:DOWN, ^ref, :process, ^pid, {:shutdown, {:raise, exception, stacktrace}}} ->
        reraise exception, stacktrace

      {:DOWN, ^ref, :process, ^pid, reason} ->
        exit(reason)
    end

    {^token, persisted} = :persistent_term.get(key)
    persisted
  end

  defp persisted_attribute!(module) do
    case List.keyfind(module.module_info(:attributes), :spark_persisted, 0) do
      {:spark_persisted, [encoded]} when is_binary(encoded) ->
        decode_persisted!(module, encoded)

      nil ->
        raise "the persisted DSL state of `#{inspect(module)}` is stored in its " <>
                "attributes chunk, but the loaded module has no `spark_persisted` " <>
                "attribute. Was the chunk stripped from the .beam file?"
    end
  end

  @doc false
  def __verify_spark_dsl__(parent, module, opts, extensions, env, captured_collector \\ nil) do
    parent.verify(module, opts)
    collector = captured_collector && :erlang.list_to_pid(captured_collector)

    transformers_to_run =
      extensions
      |> Enum.flat_map(& &1.transformers())
      |> Spark.Dsl.Transformer.sort()
      |> Enum.filter(& &1.after_compile?())

    dsl_config = module.spark_dsl_config()

    errors =
      extensions
      |> Enum.flat_map(& &1.verifiers())
      |> Enum.flat_map(fn verifier ->
        try do
          case verifier.verify(dsl_config) do
            :ok ->
              []

            {:warn, warnings} ->
              normalized =
                warnings
                |> List.wrap()
                |> Enum.map(fn
                  {msg, loc} -> {msg, loc}
                  msg -> {msg, nil}
                end)

              if is_pid(collector) do
                send(
                  collector,
                  {Spark.Dsl, :verifier_warnings, module, normalized}
                )
              else
                Enum.each(normalized, fn {msg, loc} ->
                  Spark.Warning.warn(msg, loc, Macro.Env.stacktrace(env))
                end)
              end

              []

            {:error, error} ->
              List.wrap(error)
          end
        rescue
          e ->
            [e]
        end
      end)

    final_errors = Enum.uniq(errors)

    cond do
      final_errors == [] ->
        module
        |> Spark.Dsl.Extension.run_transformers(
          transformers_to_run,
          dsl_config,
          env
        )

      is_pid(collector) ->
        send(collector, {Spark.Dsl, :verifier_errors, module, final_errors})
        :ok

      true ->
        case final_errors do
          [%Spark.Error.DslError{stacktrace: %{stacktrace: stacktrace}} = error] ->
            reraise error, stacktrace

          [error] ->
            raise error

          errors ->
            raise Spark.Error.DslError,
              message:
                "Multiple Errors Occurred\n\n" <>
                  Enum.map_join(errors, "\n---\n", fn
                    %Spark.Error.DslError{stacktrace: %{stacktrace: stacktrace}} = error ->
                      Exception.format(:error, error, stacktrace)

                    error ->
                      {:current_stacktrace, stacktrace} =
                        Process.info(self(), :current_stacktrace)

                      Exception.format(:error, error, stacktrace)
                  end)
        end
    end
  catch
    kind, %Spark.Error.DslError{location: location} = reason ->
      Spark.Warning.warn(
        Exception.format(kind, reason, __STACKTRACE__),
        location,
        __STACKTRACE__
      )

    kind, reason ->
      Spark.Warning.warn(
        """
        Exception while verifying `#{inspect(module)}:`
        #{Exception.format(kind, reason, __STACKTRACE__)}
        """,
        nil,
        __STACKTRACE__
      )
  end

  def is?(module, type) when is_atom(module) do
    module.spark_is() == type
  rescue
    _ -> false
  end

  def is?(_module, _type), do: false

  def handle_fragments(dsl_config, fragments) do
    fragments
    |> List.wrap()
    |> Enum.reduce(dsl_config, fn fragment, acc ->
      config = Map.delete(fragment.spark_dsl_config(), :persist)

      Map.merge(acc, config, fn
        key, left_config, right_config ->
          %{
            entities: (left_config[:entities] || []) ++ (right_config[:entities] || []),
            opts:
              merge_with_warning(
                left_config[:opts] || [],
                right_config[:opts] || [],
                key,
                "fragment: #{fragment}"
              ),
            opts_anno:
              Keyword.merge(left_config[:opts_anno] || [], right_config[:opts_anno] || []),
            section_anno: right_config[:section_anno] || left_config[:section_anno]
          }
      end)
    end)
  end

  @doc false
  def merge_with_warning(left, right, path, overwriting_by \\ nil) do
    Keyword.merge(left, right, fn
      _, left, left ->
        left

      key, left, right ->
        by =
          if overwriting_by do
            " by #{overwriting_by}"
          else
            ""
          end

        Spark.Warning.warn(
          "#{Enum.join(path ++ [key], ".")} is being overwritten from #{inspect(left)} to #{inspect(right)}#{by}"
        )

        right
    end)
  end
end
