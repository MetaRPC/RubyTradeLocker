# frozen_string_literal: true

# Version 4 of the rules: one spelling of an id, no adopted positions, a fixed id after a restart, what dump tools show.
require_relative "test_rules3"
require "English"
require "socket"
require "tmpdir"

module TradeLockerTests
  class SpellingTest < FakeServiceTest
    SPELLINGS = [GUID.upcase, GUID.delete("-"), GUID.delete("-").upcase].freeze

    def order = PB::PlaceOrderRequest.new(symbol_id: "7", side: "buy", type: "market", quantity: SDK.dec(1))

    def with_id(id)
      account = SDK::TradeLockerAccount.new("key-1", grpc_server: @server.address, id: id)
      account.authenticate(PB::AuthenticationRequest.new)
      yield account
    ensure
      account&.close
    end

    def test_every_spelling_is_the_same_connection
      SPELLINGS.each do |id|
        with_id(id) do |account|
          assert_equal GUID, account.id
          account.connect("42")
          assert_equal [GUID, [GUID], GUID], [@state.connects.last, account.connection_ids, account.id]
          command = account.order_send(order, connection_id: id)
          assert_equal [GUID, GUID], [@state.metadata["OrderSend"]["id"], account.connection_of(command)]
          lost = SDK::TradeOutcomeUnknown.new("OrderSend", command.client_request_id, CODES::UNAVAILABLE, id)
          SDK::TradeLockerService.new(account).resolve_outcome(lost)
          assert_equal GUID, @state.metadata["GetCommand"]["id"]
          account.disconnect(id)
          assert_empty account.connection_ids
        end
      end
      other = @account
      other.authenticate(PB::AuthenticationRequest.new)
      other.connect("42", connection_id: GUID.upcase)
      assert_equal [GUID, [GUID]], [other.id, other.connection_ids]
    end

    def test_a_list_of_the_old_account_is_not_used_in_any_spelling
      SPELLINGS.each do |id|
        @state.symbols_of = Hash.new([%w[7 EURUSD]])
        with_id(id) do |account|
          sugar = SDK::TradeLockerSugar.new(account)
          account.connect("42")
          sugar.buy_market("EURUSD", 1)
          account.disconnect(id)
          @state.symbols_of = Hash.new([%w[41 EURUSD], %w[7 XAUUSD]])
          account.connect("43")
          sugar.buy_market("EURUSD", 1)
          assert_equal "41", @state.requests["OrderSend"].symbol_id
          account.disconnect
        end
      end
    end

    def test_nothing_is_sent_while_a_connect_is_late_or_lost_in_any_spelling
      SPELLINGS.each do |id|
        with_id(id) do |account|
          account.connect("42")
          account.disconnect
          @state.reset
          @state.connect_failure = [CODES::UNAVAILABLE, ""]
          refused { account.connect("43") }
          [nil, id, GUID].each { |connection| assert_equal "CONNECTION_REPLACED", refused { account.order_send(order, connection_id: connection) }.code }
          @state.connect_failure = nil
          @state.connect_delay = 1.5
          thread = background { account.connect("43") }
          wait_until { @state.count("Connect") == 2 }
          [nil, id].each { |connection| assert_equal "CONNECTION_REPLACED", refused { account.order_send(order, connection_id: connection) }.code }
          assert_equal 0, @state.count("OrderSend")
          thread.value
          @state.connect_delay = 0
          account.disconnect
        end
      end
    end

    def test_request_ids_keep_their_spelling
      @account.order_send(order.tap { |o| o.client_request_id = "Signal-ABC" })
      assert_equal "Signal-ABC", @state.requests["OrderSend"].client_request_id
      assert_equal "Signal-ABC", SDK::TradeLockerAccount.request_id("Signal-ABC")
    end
  end

  class OwnPositionTest < FakeServiceTest
    # What the account holds after the order.
    def after(*positions)
      @state.define_singleton_method(:trade) { |operation, request, call| super(operation, request, call).tap { self.positions = positions } }
    end

    def test_another_trade_is_never_adopted
      @state.no_position_id = true
      @state.trade_state = :COMPLETED
      @state.positions = []
      [%w[other 7 5000], %w[other 7 1000], %w[other 7 400]].each do |position|
        @state.positions = []
        after(position)
        result = @sugar.buy_market_and_wait("EURUSD", 1000)
        assert_equal [nil, nil, nil, %w[other]], [result.position, result.size, result.filled, result.candidates.map(&:id)]
        assert_includes result.warning, "named none"
        assert_raises(ArgumentError) { @sugar.close(result.position_id, result.filled) }
      end
    end

    def test_a_named_position_that_does_not_show_up_is_not_replaced
      @state.trade_state = :COMPLETED
      @state.positions = []
      after(%w[other 7 1000])
      result = @sugar.buy_market_and_wait("EURUSD", 1000)
      assert_equal [nil, nil, %w[other]], [result.position, result.filled, result.candidates.map(&:id)]
    end

    def test_the_confirmed_position_names_it_as_well
      @state.trade_state = :COMPLETED
      @state.no_position_id = true
      @state.positions = []
      @state.define_singleton_method(:trade) do |operation, request, call|
        super(operation, request, call).tap do |command|
          self.positions = [%w[c1 7 1000], %w[other 7 1000]]
          command.confirmed_position = Fake::PB::Position.new(id: "c1")
        end
      end
      result = @sugar.buy_market_and_wait("EURUSD", 1000)
      assert_equal ["c1", 1000, []], [result.position_id, result.filled, result.candidates]
    end

    def test_more_than_was_ordered_is_not_ours
      @state.trade_state = :COMPLETED
      @state.positions = [%w[p9 7 100]]
      after(%w[p9 7 6100])
      result = @sugar.buy_market_and_wait("EURUSD", 1000)
      assert_equal ["p9", :existed, nil], [result.position_id, result.origin, result.filled]
      @state.positions = []
      after(%w[p9 7 1001])
      assert_nil @sugar.buy_market_and_wait("EURUSD", 1000).filled
    end

    def test_a_killed_or_rejected_order_has_no_position
      @state.positions = []
      @state.trade_state = :REJECTED
      after(%w[p9 7 1000])
      result = @sugar.buy_market_and_wait("EURUSD", 1000)
      assert_equal [nil, [], nil], [result.position, result.candidates, result.warning]
    end

    def test_an_older_position_that_is_gone_or_smaller_is_reported
      @state.no_position_id = true
      @state.trade_state = :COMPLETED
      { "gone" => [], "smaller" => [["old", "7", "400", "buy"]], "turned" => [["old", "7", "500", "sell"]] }.each do |what, positions|
        @state.positions = [["old", "7", "1000", "buy"], ["elsewhere", "8", "5", "buy"]]
        after(*positions, ["elsewhere", "8", "5", "buy"])
        result = @sugar.sell_market_and_wait("EURUSD", 1000)
        assert_equal [nil, nil, %w[old]], [result.position, result.filled, result.older.map(&:id)], what
        assert_includes result.warning, "Nobody can tell what this order did"
      end
      @state.positions = [["old", "7", "1000", "buy"]]
      after(["old", "7", "1000", "buy"])
      result = @sugar.sell_market_and_wait("EURUSD", 1000)
      assert_equal [[], []], [result.older, result.candidates], "nothing changed"
    end
  end

  class FixedIdTest < FakeServiceTest
    def restarted
      account = SDK::TradeLockerAccount.new("key-1", grpc_server: @server.address, id: GUID)
      @state.disconnects.clear
      yield account
      account
    ensure
      account&.close
    end

    def test_a_fixed_id_counts_from_the_first_call_or_stream
      order = PB::PlaceOrderRequest.new(symbol_id: "7", side: "buy", type: "market", quantity: SDK.dec(1))
      uses = {
        "nothing" => ->(_) {}, "a read" => ->(a) { a.symbols }, "a trade" => ->(a) { a.order_send(order) }, "a stream" => ->(a) { a.on_quotes("7") { break } },
        "a command" => ->(a) { a.get_command("OrderSend", "request-1") },
        "a lost trade" => lambda { |a|
          @state.trade_failure = CODES::UNAVAILABLE
          refused(SDK::TradeOutcomeUnknown) { a.order_send(order) }
        },
        "a lost read" => lambda { |a|
          @state.fail_all = CODES::UNAVAILABLE
          refused { a.symbols }
        }
      }
      uses.each do |what, use|
        restarted do |account|
          use.call(account)
          @state.fail_all = @state.trade_failure = nil
          assert_equal what == "nothing" ? [] : [GUID], account.connection_ids, what
          assert_empty account.disconnect_all
          assert_equal [GUID], @state.disconnects, what
          assert_empty account.connection_ids
        end
      end
    end

    def test_it_stops_counting_only_when_the_service_says_so
      restarted do |account|
        account.symbols
        @state.disconnect_broken = GUID
        assert_equal [GUID], account.disconnect_all
        assert_equal [GUID], account.connection_ids
        @state.define_singleton_method(:saw) do |method, request, call|
          raise GRPC::NotFound, "TERMINAL_INSTANCE_NOT_FOUND: gone" if method == "AccountSummary"

          super(method, request, call)
        end
        assert_equal "TERMINAL_INSTANCE_NOT_FOUND", refused { account.account_summary }.code
        assert_empty account.connection_ids
      end
    end

    def test_not_found_on_a_read_is_not_believed_after_an_unclear_connect
      restarted do |account|
        account.authenticate(PB::AuthenticationRequest.new)
        @state.connect_failure = [CODES::UNAVAILABLE, ""]
        refused { account.connect("42") }
        @state.define_singleton_method(:saw) { |*| raise GRPC::NotFound, "TERMINAL_INSTANCE_NOT_FOUND: not yet" }
        refused { account.connect_by_token }
        assert_equal [GUID], account.connection_ids
      end
    end
  end

  class DumpTest < FakeServiceTest
    def dumps(object)
      log = StringIO.new
      Logger.new(log).info(object)
      [object.inspect, object.to_s, object.pretty_inspect, "#{object}", format("%p %s", object, object), object.to_json, JSON.generate({ "x" => object }),
       JSON.pretty_generate([object]), YAML.dump(object), YAML.dump({ "x" => [object] }), log.string]
    end

    def test_messages_with_secrets_do_not_show_them
      secrets = { access_token: "SECRET-1", refresh_token: "SECRET-2", email: "SECRET-3", password: "SECRET-4\"x" }
      messages = [PB::AuthenticationRequest.new(**secrets), PB::AuthenticationReply.new(grant_id: "SECRET-5"), PB::ConnectRequest.new(grant_id: "SECRET-6", account_id: "a\"b"),
                  PB::ConnectionData.new(id: "SECRET-7"), PB::ConnectionReply.new(data: PB::ConnectionData.new(id: "SECRET-8")),
                  PB::ReconnectData.new(id: "SECRET-9"), PB::ReconnectReply.new(data: PB::ReconnectData.new(id: "SECRET-0"))]
      messages.each { |message| dumps(message).each { |text| refute_includes text, "SECRET", message.class.name } }
      assert_equal ["SECRET-4\"x", "a\"b"], [messages[0].password, messages[2].account_id], "the fields work as always"
      assert_equal messages[0], PB::AuthenticationRequest.decode(PB::AuthenticationRequest.encode(messages[0]))
      assert_includes PB::ConnectionData.encode_json(messages[3]), "SECRET-7", "asked for explicitly"
    end

    def test_errors_and_results_can_be_dumped_and_show_no_full_connection_id
      error = SDK::ApiException.new("A_CODE", "a \"quoted\" text\nwith lines", 9)
      error.connection_id = GUID
      lost = SDK::TradeOutcomeUnknown.new("OrderSend", "request-1", CODES::UNAVAILABLE, GUID)
      lost.results = [SDK::CloseResult.new("p\"1", "request-2", true, PB::Command.new(state: :COMPLETED, error_code: "x\"y"), error)]
      result = SDK::MarketResult.new(PB::Command.new, PB::Position.new(id: "p\"1"), :new, nil, [], [], true, error)
      [error, lost, lost.results[0], result, SDK::StreamReconnect.new("OnQuotes", "A_CODE", error)].each do |object|
        dumps(object).each { |text| refute_includes text, GUID, object.class.name }
      end
      assert_includes YAML.dump(error), "A_CODE"
    end
  end

  # Starts an example as the main program of a process of its own.
  module ExampleProgram
    class Program
      attr_reader :exit_status

      def initialize(folder, name, env)
        @folder = folder
        @out = File.join(folder, "output.txt")
        @stop = File.join(folder, "stop")
        helper = File.join(folder, "helper.rb")
        File.write(helper, <<~RUBY)
          $stdout.sync = true
          Thread.new do
            sleep(0.1) until File.exist?(#{@stop.inspect})
            Process.kill("INT", Process.pid)
          end
          # Bundler reads the gemspec and so loads this file, but not the SDK. The example must load the SDK all the same.
          require #{File.expand_path("../lib/metarpc_tradelocker/version", __dir__).inspect}
        RUBY
        example = File.expand_path("../examples/#{name}.rb", __dir__)
        @pid = Process.spawn(env, RbConfig.ruby, "-r", helper, example, in: File::NULL, out: @out, err: [:child, :out])
      end

      def output = File.read(@out, encoding: "UTF-8")
      def report = "exit status #{@exit_status.inspect}, output of the program:\n#{output}"
      def send_ctrl_c = File.write(@stop, "")

      def ended?
        return true if @ended
        return false unless Process.wait(@pid, Process::WNOHANG)

        @exit_status = $CHILD_STATUS.exitstatus
        @ended = true
      end

      # Until the block is true. It fails at once when the program ends before that.
      def wait(message, seconds)
        stop_at = Time.now + seconds
        until yield
          raise Minitest::Assertion, "#{message}: the program ended. #{report}" if ended?
          raise Minitest::Assertion, "#{message} in #{seconds} s. #{report}" if Time.now > stop_at

          sleep(0.05)
        end
      end

      def join(message, seconds)
        stop_at = Time.now + seconds
        until ended?
          raise Minitest::Assertion, "#{message} in #{seconds} s. #{report}" if Time.now > stop_at

          sleep(0.05)
        end
      end

      def finish
        return if ended?

        Process.kill("KILL", @pid)
        Process.wait(@pid)
      end
    end

    def example(name, env)
      Dir.mktmpdir do |folder|
        program = Program.new(folder, name, env)
        yield program
      ensure
        program&.finish
      end
    end
  end

  # With Bundler (bundle exec), the version is loaded before the example, but not the SDK.
  class BundlerTest < Minitest::Test
    include ExampleProgram

    def test_every_example_loads_the_sdk_under_bundler
      listener = TCPServer.new("127.0.0.1", 0)
      closed_port = listener.local_address.ip_port
      listener.close
      env = { "MRPC_GRPC_SERVER" => "http://127.0.0.1:#{closed_port}", "CTRADER_ACCESS_TOKEN" => "x",
              "TRADELOCKER_EMAIL" => "a@example.com", "TRADELOCKER_PASSWORD" => "x", "TRADELOCKER_SERVER" => "SIM" }
      %w[quickstart streaming low_level trading].each do |name|
        example(name, env) do |program|
          program.join("#{name} did not end", 60)
          assert_includes program.output, "UNAVAILABLE", program.report
          refute_includes program.output, "NameError", program.report
          assert_equal 1, program.exit_status, program.report
        end
      end
    end
  end
end
