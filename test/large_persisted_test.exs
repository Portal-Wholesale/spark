# SPDX-FileCopyrightText: 2026 spark contributors <https://github.com/ash-project/spark/graphs/contributors>
#
# SPDX-License-Identifier: MIT

defmodule Spark.LargePersistedTest do
  # Changes the `:spark` application environment.
  use ExUnit.Case, async: false

  defmodule Extension do
    @moduledoc false
    use Spark.Dsl.Extension, sections: [%Spark.Dsl.Section{name: :settings, schema: []}]
  end

  defmodule Dsl do
    @moduledoc false
    use Spark.Dsl, default_extensions: [extensions: Spark.LargePersistedTest.Extension]
  end

  setup do
    previous = Application.fetch_env(:spark, :persisted_attribute_threshold)

    on_exit(fn ->
      case previous do
        {:ok, value} -> Application.put_env(:spark, :persisted_attribute_threshold, value)
        :error -> Application.delete_env(:spark, :persisted_attribute_threshold)
      end
    end)
  end

  defp define(module, payload) do
    {:module, ^module, bytecode, _} =
      Module.create(
        module,
        quote do
          use Spark.LargePersistedTest.Dsl
          @persist {:payload, unquote(Macro.escape(payload))}
        end,
        Macro.Env.location(__ENV__)
      )

    {:ok, {^module, [attributes: attributes]}} = :beam_lib.chunks(bytecode, [:attributes])
    attributes
  end

  defp payload(size), do: Enum.map(1..size, &%{id: &1, name: "item #{&1}"})

  # Stores `term` in a module's attributes chunk the way a DSL module over the
  # threshold does, and reads it back through the same path.
  defp round_trip(module, term) do
    encoded = Spark.Dsl.__encode_persisted__(term)
    store(module, encoded)
    Spark.Dsl.__persisted_from_attribute__(module, Spark.Dsl.__persisted_token__(encoded))
  end

  defp store(module, encoded) do
    {:module, ^module, _, _} =
      Module.create(
        module,
        quote do
          Module.register_attribute(__MODULE__, :spark_persisted, persist: true)
          @spark_persisted unquote(encoded)
        end,
        Macro.Env.location(__ENV__)
      )
  end

  test "persisted state over the threshold is stored in the attributes chunk" do
    Application.put_env(:spark, :persisted_attribute_threshold, 1_000)
    module = Module.concat(__MODULE__, Large)
    payload = payload(200)

    attributes = define(module, payload)

    assert [encoded] = Keyword.fetch!(attributes, :spark_persisted)
    assert is_binary(encoded)
    assert module.persisted().payload == payload
    assert byte_size(encoded) < :erlang.external_size(module.persisted())
    assert module.persisted(:payload, nil) == payload
    assert module.persisted(:missing, :default) == :default
    assert module.fetch_persisted(:payload) == {:ok, payload}
    assert module.fetch_persisted(:missing) == :error
    assert module.spark_dsl_config().persist.payload == payload

    assert Spark.Dsl.Extension.get_persisted(module, :payload) ==
             payload
  end

  test "persisted state under the threshold is compiled into persisted/0" do
    Application.put_env(:spark, :persisted_attribute_threshold, 1_000)
    module = Module.concat(__MODULE__, Small)
    payload = payload(2)

    attributes = define(module, payload)

    refute Keyword.has_key?(attributes, :spark_persisted)
    assert module.persisted().payload == payload
    assert module.fetch_persisted(:payload) == {:ok, payload}
  end

  test "the default threshold keeps ordinary persisted state in persisted/0" do
    Application.delete_env(:spark, :persisted_attribute_threshold)

    attributes = define(Spark.LargePersistedTest.Default, payload(200))

    refute Keyword.has_key?(attributes, :spark_persisted)
  end

  test "an :infinity threshold never uses the attributes chunk" do
    Application.put_env(:spark, :persisted_attribute_threshold, :infinity)

    attributes = define(Spark.LargePersistedTest.Infinity, payload(200))

    refute Keyword.has_key?(attributes, :spark_persisted)
  end

  test "a recompiled module returns its new persisted state" do
    Application.put_env(:spark, :persisted_attribute_threshold, 1_000)
    module = Module.concat(__MODULE__, Recompiled)
    first = payload(200)
    second = payload(300)

    define(module, first)
    assert module.persisted(:payload, nil) == first

    ExUnit.CaptureIO.capture_io(:stderr, fn ->
      define(module, second)
    end)

    assert module.persisted(:payload, nil) == second
  end

  test "a recompiled module with one changed value is not served the cached one" do
    Application.put_env(:spark, :persisted_attribute_threshold, 1_000)
    module = Module.concat(__MODULE__, RecompiledOneValue)
    first = payload(200)
    second = List.update_at(first, 100, &%{&1 | name: "changed"})

    define(module, first)
    assert module.persisted(:payload, nil) == first

    ExUnit.CaptureIO.capture_io(:stderr, fn ->
      define(module, second)
    end)

    assert module.persisted(:payload, nil) == second
  end

  test "every kind of term round-trips exactly" do
    term = all_terms()
    decoded = round_trip(Module.concat(__MODULE__, AllTerms), term)

    assert decoded === term
    assert Enum.at(decoded.other, 3).(1) == 4
    assert [<<0::1, 0::63>>, <<1::1, 0::63>> | _] = Enum.map(decoded.floats, &<<&1::float>>)
  end

  # The table is built from the term's external format; walking the decoded term
  # instead is only a fallback for encodings that walk does not know.
  test "every kind of term is encoded from its external format" do
    :erlang.trace_pattern({Spark.Dsl, :encode_persisted, 2}, true, [:local])
    :erlang.trace(:new_processes, true, [:call])

    try do
      Spark.Dsl.__encode_persisted__(all_terms())
    after
      :erlang.trace(:new_processes, false, [:call])
      :erlang.trace_pattern({Spark.Dsl, :encode_persisted, 2}, false, [:local])
    end

    refute_received {:trace, _, :call, _}
  end

  # Covers every encoding `:erlang.term_to_binary/1` uses for these terms.
  defp all_terms do
    pid = self()
    ref = make_ref()
    port = hd(Port.list())
    offset = 3
    closure = fn x -> x + offset end
    large_map = Map.new(1..40, &{&1, "value #{&1}"})

    %{
      atoms: [
        nil,
        true,
        :atom,
        :"with spaces",
        :ünïcödé,
        String.to_atom(String.duplicate("a", 255)),
        # Over 255 bytes, so not a small atom.
        String.to_atom(String.duplicate("ü", 255))
      ],
      integers: [0, 1, 2, 255, 256, -1, {1}, -(2 ** 31), 2 ** 31, 2 ** 70, -(2 ** 70), 2 ** 3000],
      floats: [0.0, -0.0, 1.5, -2.5e-300, 1.0e300, 1.0, 1],
      binaries: [
        "",
        "short",
        String.duplicate("long", 100),
        <<1::1>>,
        <<1::3>>,
        <<255, 7::5>>
      ],
      lists: [
        [],
        [[]],
        [1 | 2],
        [:a, :b | "tail"],
        [1, 2 | {3}],
        ~c"charlist",
        Enum.to_list(0..255),
        List.duplicate(7, 70_000),
        Enum.to_list(254..258)
      ],
      tuples: [{}, {1}, {{1}}, {:a, [1, 2], %{b: 3}}, List.to_tuple(Enum.to_list(1..300))],
      maps: [%{}, %{1 => :int, 1.0 => :float, {1} => :tuple, [] => :list}, large_map],
      struct: %URI{host: "example.com", port: 443},
      other: [pid, ref, port, closure, &String.upcase/1, fn -> :ok end]
    }
  end

  test "equal subterms are rebuilt shared" do
    large_map = Map.new(1..40, &{&1, [&1]})
    # Equal, but built in different orders.
    large_map_reversed = Map.new(40..1//-1, &{&1, [&1]})
    item = %{id: 1, tags: ["a", "b"], ratio: 0.5}

    [map_a, map_b, item_a, item_b, float_a, float_b] =
      round_trip(Module.concat(__MODULE__, SharedSubterms), [
        large_map,
        large_map_reversed,
        item,
        %{id: 1, tags: ["a", "b"], ratio: 0.5},
        0.5,
        item.ratio
      ])

    assert map_a == large_map
    assert :erts_debug.same(map_a, map_b)
    assert :erts_debug.same(item_a, item_b)
    assert :erts_debug.same(float_a, float_b)
    assert :erts_debug.same(float_a, item_a.ratio)
  end

  test "a heavily shared term takes about its shared size in :persistent_term" do
    tags = Enum.map(1..100, &"tag #{&1}")
    items = Enum.map(1..1_000, &%{id: &1, name: "item #{&1}", tags: tags})
    term = %{items: List.duplicate(items, 20), by_id: Map.new(items, &{&1.id, &1})}

    shared_bytes = :erts_debug.size(term) * :erlang.system_info(:wordsize)
    flat_bytes = :erts_debug.flat_size(term) * :erlang.system_info(:wordsize)
    assert flat_bytes > 100 * shared_bytes

    module = Module.concat(__MODULE__, HeavilyShared)
    encoded = Spark.Dsl.__encode_persisted__(term)
    store(module, encoded)
    before = :persistent_term.info().memory

    decoded =
      Spark.Dsl.__persisted_from_attribute__(module, Spark.Dsl.__persisted_token__(encoded))

    growth = :persistent_term.info().memory - before

    assert decoded == term
    assert growth < 1.2 * shared_bytes
    assert byte_size(encoded) < shared_bytes
  end

  test "a chunk in an older format raises instead of decoding" do
    module = Module.concat(__MODULE__, OldFormat)
    encoded = :erlang.term_to_binary(%{payload: payload(200)}, compressed: 6)
    store(module, encoded)

    assert_raise RuntimeError, ~r/different version of Spark.*Recompile/s, fn ->
      Spark.Dsl.__persisted_from_attribute__(module, Spark.Dsl.__persisted_token__(encoded))
    end
  end

  test "a chunk referring to a node it does not define raises naming the node" do
    module = Module.concat(__MODULE__, DanglingNode)
    <<header::binary-size(16), _::binary>> = Spark.Dsl.__encode_persisted__([1])
    encoded = header <> :erlang.term_to_binary({0, [{:list, [{1}, 7]}]})
    store(module, encoded)

    error =
      assert_raise RuntimeError, fn ->
        Spark.Dsl.__persisted_from_attribute__(module, Spark.Dsl.__persisted_token__(encoded))
      end

    assert error.message =~ ~r/refers to node 7 before defining it.*Recompile/s
  end

  test "concurrent reads return the same value" do
    Application.put_env(:spark, :persisted_attribute_threshold, 1_000)
    module = Module.concat(__MODULE__, Concurrent)
    payload = payload(200)
    define(module, payload)

    results =
      1..20
      |> Task.async_stream(fn _ -> module.persisted(:payload, nil) end)
      |> Enum.map(fn {:ok, value} -> value end)

    assert Enum.all?(results, &(&1 == payload))
  end

  test "the first read returns the shared copy, not a private decoded one" do
    Application.put_env(:spark, :persisted_attribute_threshold, 1_000)
    module = Module.concat(__MODULE__, Shared)
    define(module, payload(200))
    # Defining the module may already have cached the state; force a fresh decode.
    :persistent_term.erase({Spark.Dsl, :persisted, module})

    # Compared inside the reading process: sending the value back would copy it.
    same? =
      Task.async(fn ->
        first = module.persisted()
        {_token, shared} = :persistent_term.get({Spark.Dsl, :persisted, module})
        :erts_debug.same(first, shared)
      end)
      |> Task.await()

    assert same?
  end

  test "an invalid threshold raises" do
    Application.put_env(:spark, :persisted_attribute_threshold, "1MB")

    assert_raise ArgumentError, ~r/persisted_attribute_threshold/, fn ->
      define(Spark.LargePersistedTest.Invalid, payload(2))
    end
  end
end
