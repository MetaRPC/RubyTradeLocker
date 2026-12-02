# frozen_string_literal: true

# Tests against an in-process fake service. Run all tests: ruby test/all.rb
require_relative "fake"
require "stringio"

module TradeLockerTests
  SDK = MetaRPC::TradeLocker
  PB = SDK::PB
  CODES = GRPC::Core::StatusCodes
  GUID = "0f8fad5b-d9cb-469f-a165-708677289511"
  LOST = [CODES::UNAVAILABLE, CODES::DEADLINE_EXCEEDED, CODES::UNKNOWN, CODES::INTERNAL, CODES::CANCELLED, CODES::DATA_LOSS].freeze
  TRADES = {
    "OrderSend" => ->(a) { a.order_send(PB::PlaceOrderRequest.new(symbol_id: "7", side: "buy", type: "market", quantity: SDK.dec(1))) },
    "OrderCancel" => ->(a) { a.order_cancel(PB::CancelOrderRequest.new(order_id: "o1")) },
    "OrderModify" => ->(a) { a.order_modify(PB::ModifyOrderRequest.new(order_id: "o1")) },
    "PositionClose" => ->(a) { a.position_close(PB::ClosePositionRequest.new(position_id: "p1", quantity: SDK.dec(1))) },
    "PositionModify" => ->(a) { a.position_modify(PB::ModifyPositionRequest.new(position_id: "p1")) }
  }.freeze

  class FakeServiceTest < Minitest::Test
    def setup
      @state = Fake::State.new
      @server = Fake::Server.new(@state)
      @account = SDK::TradeLockerAccount.new("key-1", grpc_server: @server.address)
      @service = SDK::TradeLockerService.new(@account)
      @sugar = SDK::TradeLockerSugar.new(@service)
    end

    def teardown
      @account.close
      @server.stop
    end

    def sign_in
      @account.authenticate_with_password("a@example.com", "secret", "DEMO")
      @account.connect(@account.accounts[0].account_id)
    end

    def with_env(value)
      old = ENV.fetch("MRPC_API_KEY", nil)
      ENV["MRPC_API_KEY"] = value
      yield
    ensure
      ENV["MRPC_API_KEY"] = old
    end

    def refused(kind = SDK::ApiException, &block) = assert_raises(kind, &block)

    def wait_until
      100.times do
        return if yield

        sleep(0.05)
      end
      flunk "it did not happen in time"
    end

    # Runs the block on a thread and returns the thread. Its error is kept, not printed.
    def background
      Thread.new do
        Thread.current.report_on_exception = false
        yield
      end
    end
  end

  class SignInTest < FakeServiceTest
    def test_sign_in_sends_the_key_without_an_id_and_connect_sets_the_id
      sign_in
      assert_equal "key-1", @state.metadata["Authenticate"]["apikey"]
      refute_includes @state.metadata["Authenticate"], "id"
      assert_match(/\A\h{8}-(\h{4}-){3}\h{12}\z/, @state.metadata["Connect"]["id"], "the SDK chooses the connection id")
      sent = @state.requests["Authenticate"]
      assert_equal %w[a@example.com secret DEMO], [sent.email, sent.password, sent.server]
      kept = @account.instance_variables.map { |name| @account.instance_variable_get(name).inspect }.join
      refute_includes kept, "secret"
      assert_equal "grant-1", @account.grant_id
      assert_equal @state.metadata["Connect"]["id"], @account.id
      assert_equal BigDecimal("10000.12345678"), @service.balance
      assert_nil @service.equity
      assert_equal @account.id, @state.metadata["AccountSummary"]["id"]
      assert_equal "key-1", @state.metadata["AccountSummary"]["apikey"]
    end

    def test_the_id_goes_with_trades_and_streams_but_never_with_a_sign_in
      sign_in
      @sugar.buy_market("EURUSD", 1000)
      assert_equal @account.id, @state.metadata["OrderSend"]["id"]
      @account.on_quotes(["7"]) { break }
      assert_equal @account.id, @state.metadata["OnQuotes"]["id"]
      sign_in
      refute_includes @state.metadata["Authenticate"], "id"
      assert_equal 2, @state.connects.uniq.size, "the id of the earlier connection must not be sent"
    end

    def test_an_id_of_the_caller_is_sent_on_connect_but_never_on_authenticate
      account = SDK::TradeLockerAccount.new("key-1", grpc_server: @server.address, id: GUID)
      2.times do
        account.authenticate(PB::AuthenticationRequest.new)
        account.connect("42")
        refute_includes @state.metadata["Authenticate"], "id"
        assert_equal GUID, @state.metadata["Connect"]["id"]
      end
    ensure
      account&.close
    end

    def test_a_refused_connect_keeps_the_reason_and_is_not_retried
      e = refused { @account.connect("42", "wrong") }
      assert_equal ["GRANT_NOT_FOUND", CODES::NOT_FOUND, "NOT_FOUND"], [e.code, e.status_code, e.status_name]
      assert_equal "GRANT_NOT_FOUND: sign in again", e.message
      assert_kind_of GRPC::NotFound, e.cause
      assert_equal 1, @state.count("Connect")
      assert_equal ["", "", []], [@account.id, @account.grant_id, @account.connection_ids]
    end

    def test_a_connect_without_a_connection_id_is_an_error
      @state.connect_without_id = true
      assert_equal "INTERNAL", refused { @account.connect("42", "grant-1") }.code
      assert_equal ["", ""], [@account.id, @account.grant_id]
    end

    def test_sign_in_and_connection_calls_are_sent_once
      @state.fail_all = CODES::UNAVAILABLE
      calls = {
        "Authenticate" => -> { @account.authenticate(PB::AuthenticationRequest.new) }, "Connect" => -> { @account.connect("42") },
        "Reconnect" => -> { @account.reconnect(force: true) }, "Disconnect" => -> { @account.disconnect }
      }
      calls.each do |name, call|
        assert_equal "SERVICE_STARTING", refused(&call).code
        assert_equal 1, @state.count(name), name
      end
    end

    def test_a_blank_key_never_reaches_the_service
      with_env(" ") do
        account = SDK::TradeLockerAccount.new("  ")
        assert_equal ["TRIAL", "tl.mrpc.pro:443"], [account.api_key, account.grpc_server]
      end
      with_env("from-env") do
        assert_equal "from-env", SDK::TradeLockerAccount.new.api_key
        assert_equal "mine", SDK::TradeLockerAccount.new("mine").api_key
      end
      with_env(nil) { assert_equal "TRIAL", SDK::TradeLockerAccount.new.api_key }
      ["not-a-guid", "{#{GUID}}", GUID.sub("-", ""), "#{GUID}\n"].each { |bad| assert_raises(ArgumentError) { SDK::TradeLockerAccount.new("k", id: bad) } }
      assert_equal GUID, SDK::TradeLockerAccount.new("k", id: GUID.delete("-")).id
      assert_predicate SDK::TradeLockerAccount.new("trial"), :trial?
      refute_predicate @account, :trial?
    end

    def test_the_server_address_is_checked
      { "h:1" => [true, "h:1"], "https://h" => [true, "h:443"], "http://localhost:5/" => [false, "localhost:5"], "h" => [true, "h:443"],
        "http://127.0.0.1" => [false, "127.0.0.1:80"], "http://[::1]:7" => [false, "[::1]:7"], "http://LOCALHOST" => [false, "LOCALHOST:80"] }.each do |given, expected|
        assert_equal expected, @account.send(:parse_server, given)
      end
      ["https://", "h/path", "user@h:1", "http://h:5", "http://tl.mrpc.pro", "http://localhost.example.com", "http://127.0.0.1.example.com:1", "http://10.0.0.1"].each { |bad| assert_raises(ArgumentError) { SDK::TradeLockerAccount.new("k", grpc_server: bad) } }
    end

    def test_a_closed_account_is_not_opened_again
      @account.close
      @account.close
      assert_raises(SDK::ClosedError) { @account.symbols }
      assert_raises(RuntimeError) { @account.on_account { flunk } }
      assert_raises(RuntimeError) { TRADES["OrderSend"].call(@account) }
    end

    def test_printing_the_account_shows_no_secrets
      sign_in
      refute_match(/key-1|grant-1|#{@account.id}/, @account.inspect + @account.to_s)
    end
  end

  class ReadTest < FakeServiceTest
    def test_reads_are_retried_twice_at_most
      @state.fail_reads = 2
      assert_equal 1, @account.symbols.instruments.size
      assert_equal 3, @state.count("Symbols")
      @state.fail_reads = 5
      @state.reset
      e = refused { @account.symbols }
      assert_equal ["SERVICE_STARTING", 3], [e.code, @state.count("Symbols")]
    end

    def test_a_read_is_retried_on_unavailable_only
      [CODES::INTERNAL, CODES::UNKNOWN, CODES::DEADLINE_EXCEEDED, CODES::RESOURCE_EXHAUSTED].each do |status|
        @state.fail_all = status
        @state.reset
        assert_equal(status, refused { @account.symbols }.status_code)
        assert_equal 1, @state.count("Symbols")
      end
    end

    def test_every_read_reaches_its_method
      a = @account
      assert_equal Fake::CONNECTION_ID, a.connect_by_token.data.id
      assert_equal "other", a.account_summary(connection_id: "other") && @state.metadata["AccountSummary"]["id"]
      assert a.reconnect(force: true).data.link_was_recreated
      assert @state.requests["Reconnect"].force_reconnection
      a.reconnect
      refute @state.requests["Reconnect"].has_force_reconnection?
      assert_equal "fake", a.get_capabilities.provider
      assert_equal "d1", a.history(PB::HistoryRequest.new(from_ms: 1, to_ms: 2)).deals[0].id
      refute_respond_to a, :balance_operations
      assert_equal "connection", a.journal.entries[0].kind
      assert_equal "7", a.symbol_info("7").id
      assert_equal "USD", a.required_margin(PB::RequiredMarginRequest.new(symbol_id: "7", side: "buy", quantity: SDK.dec(1))).currency
      assert_equal 1, a.bars(PB::BarsRequest.new(symbol_id: "7", period: "M1")).bars[0].timestamp_ms
      assert_nil a.disconnect
      assert_equal 1, @state.count("Disconnect")
    end

    def test_64_bit_numbers_keep_every_digit
      @account.history(PB::HistoryRequest.new(from_ms: 9_007_199_254_740_993, to_ms: 2))
      assert_equal 9_007_199_254_740_993, @state.requests["History"].from_ms
    end

    def test_a_missing_price_is_nil_and_symbols_are_read_once
      assert_equal [BigDecimal("1.10001"), nil], @service.quote("eurusd").to_a
      @service.quote("7")
      assert_equal 1, @state.count("Symbols")
    end

    def test_positions_can_be_filtered_by_symbol
      assert_equal 2, @service.positions.size
      assert_equal %w[p1], @service.positions("EURUSD").map(&:id)
      assert_equal "SYMBOL_NOT_FOUND", refused { @service.positions("NOPE") }.code
    end

    def test_a_timeout_around_a_read_stays_a_timeout
      @account.symbols # opens the channel
      def (@state).saw(*) = sleep(1)
      assert_raises(Timeout::Error) { Timeout.timeout(0.2) { @account.symbols } }
    end

    def test_a_command_state_this_version_does_not_know_is_never_taken_for_a_known_one
      @state.command_state = 99
      assert_equal 99, @account.get_command("OrderSend", "my-request-1").state
      lost = SDK::TradeOutcomeUnknown.new("OrderSend", "my-request-1", CODES::UNAVAILABLE)
      @state.reset
      assert_equal 99, @service.resolve_outcome(lost, timeout: 3).state
      assert_operator @state.count("GetCommand"), :>=, 2
    end
  end

  class TradeTest < FakeServiceTest
    LOST.each do |status|
      define_method("test_a_trade_that_lost_its_answer_is_never_sent_again_#{status}") do
        @state.trade_failure = status
        e = refused(SDK::TradeOutcomeUnknown) { @sugar.buy_market("EURUSD", 1000) }
        assert_equal 1, @state.count("OrderSend")
        assert_equal ["OrderSend", "TRADE_OUTCOME_UNKNOWN", status], [e.operation, e.code, e.status_code]
        assert_kind_of SDK::ApiException, e
        assert_kind_of GRPC::BadStatus, e.cause
        assert_equal @state.requests["OrderSend"].client_request_id, e.client_request_id
        assert_match(/\A\h{32}\z/, e.client_request_id)
        command = @service.resolve_outcome(e)
        assert_equal [:COMPLETED, e.client_request_id, "OrderSend"], [command.state, command.client_request_id, command.operation]
        assert_equal 1, @state.count("OrderSend")
      end
    end

    TRADES.each do |name, send|
      define_method("test_#{name}_is_never_sent_again") do
        LOST.each do |status|
          @state.trade_failure = status
          @state.reset
          e = refused(SDK::TradeOutcomeUnknown) { send.call(@account) }
          assert_equal [name, status], [e.operation, e.status_code]
          assert_equal({ name => 1 }, @state.calls)
        end
      end

      define_method("test_#{name}_that_timed_out_is_never_sent_again") do
        @account.call_timeout = 1.5
        @state.trade_delay = 4
        e = refused(SDK::TradeOutcomeUnknown) { send.call(@account) }
        sleep(0.3)
        assert_equal [CODES::DEADLINE_EXCEEDED, 1], [e.status_code, @state.count(name)]
      end

      define_method("test_#{name}_inside_a_timeout_keeps_its_request_id") do
        @state.trade_delay = 5
        e = refused(SDK::TradeOutcomeUnknown) { Timeout.timeout(1.5) { send.call(@account) } }
        assert_equal @state.requests[name].client_request_id, e.client_request_id
        assert_equal [CODES::CANCELLED, 1], [e.status_code, @state.count(name)]
        refute_nil e.cause
      end
    end

    def test_a_throw_out_of_a_trade_keeps_its_request_id
      @state.trade_delay = 1
      key = Object.new
      # What Timeout.timeout of Ruby 3.2 does: an exception object that throws when it is raised in the thread.
      thrower = Class.new(StandardError) do
        define_method(:exception) { |*| Thread.current[:may_throw] ? throw(key) : self }
      end.new
      thread = background do
        Thread.current[:may_throw] = true
        catch(key) { TRADES["OrderSend"].call(@account) }
        :lost
      end
      @state.started.pop(timeout: 5)
      thread.raise(thrower)
      e = refused(SDK::TradeOutcomeUnknown) { thread.value }
      assert_equal @state.requests["OrderSend"].client_request_id, e.client_request_id
      assert_equal 1, @state.count("OrderSend")
      refute_nil e.cause
    end

    def test_a_killed_thread_stays_killed
      @state.trade_delay = 1
      thread = background { TRADES["OrderSend"].call(@account) }
      @state.started.pop(timeout: 5)
      thread.kill
      assert thread.join(5)
      assert_nil thread.value
      assert_equal 1, @state.count("OrderSend")
    end

    # An ordinary error thrown into the thread while the trade is on its way.
    [IOError, StandardError, GRPC::InvalidArgument, Class.new(StandardError)].each_with_index do |kind, i|
      define_method("test_a_trade_interrupted_by_an_exception_keeps_its_request_id_#{i}") do
        @state.trade_delay = 1
        thread = background do
          TRADES["OrderSend"].call(@account)
        rescue Exception => e # rubocop:disable Lint/RescueException
          e # an Interrupt must not end the whole test run
        end
        @state.started.pop(timeout: 5)
        thread.raise(kind, "stop")
        e = thread.value
        assert_instance_of SDK::TradeOutcomeUnknown, e
        assert_equal @state.requests["OrderSend"].client_request_id, e.client_request_id
        assert_equal [CODES::CANCELLED, 1], [e.status_code, @state.count("OrderSend")]
        assert_kind_of kind, e.cause
      end
    end

    # Ctrl+C, a signal, exit or another stop goes on as it is, so that a loop with rescue => e really stops. It says which trade was on its way.
    [Interrupt, SystemExit, Class.new(Exception)].each_with_index do |kind, i|
      define_method("test_a_stop_goes_on_and_keeps_the_request_id_#{i}") do
        @state.trade_delay = 1
        sent = 0
        thread = background do
          loop do
            sent += 1
            TRADES["OrderSend"].call(@account)
          rescue => e # rubocop:disable Style/RescueStandardError
            sent = e
          end
        rescue Exception => e # rubocop:disable Lint/RescueException
          e
        end
        @state.started.pop(timeout: 5)
        thread.raise(kind.new("stop"))
        e = thread.value
        assert_kind_of kind, e
        assert_kind_of SDK::StoppedTrade, e
        assert_equal @state.requests["OrderSend"].client_request_id, e.trade_outcome.client_request_id
        assert_equal [1, 1], [sent, @state.count("OrderSend")]
        assert_predicate e.trade_outcome, :by_caller?
      end
    end

    def test_a_trade_is_not_sent_again_when_the_server_goes_away
      @state.trade_delay = 3
      thread = background { TRADES["PositionClose"].call(@account) }
      @state.started.pop(timeout: 5)
      @server.stop
      refused(SDK::TradeOutcomeUnknown) { thread.value }
      assert_equal 1, @state.count("PositionClose")
    end

    def test_a_trade_to_a_server_that_is_not_there_is_an_unknown_outcome
      @server.stop
      e = refused(SDK::TradeOutcomeUnknown) { TRADES["OrderSend"].call(@account) }
      assert_equal CODES::UNAVAILABLE, e.status_code
    end

    def test_an_unreadable_answer_is_an_unknown_outcome
      server = Fake::Server.new(@state, trading: Fake::GarbageTrading)
      account = SDK::TradeLockerAccount.new("key-1", grpc_server: server.address)
      e = refused(SDK::TradeOutcomeUnknown) { TRADES["OrderSend"].call(account) }
      assert_equal [CODES::INTERNAL, 1], [e.status_code, @state.count("OrderSend")]
      assert_kind_of Google::Protobuf::ParseError, e.cause
    ensure
      account&.close
      server&.stop
    end

    def test_an_unknown_execution_is_not_reported_as_finished
      @state.trade_failure = CODES::UNAVAILABLE
      @state.command_state = :EXECUTION_UNKNOWN
      e = refused(SDK::TradeOutcomeUnknown) { @sugar.buy_market("EURUSD", 1) }
      command = @service.resolve_outcome(e, timeout: 3)
      assert_equal :EXECUTION_UNKNOWN, command.state
      assert_operator @state.count("GetCommand"), :>=, 2
    end

    def test_resolve_outcome_waits_for_a_late_record_and_returns_nil_without_one
      lost = SDK::TradeOutcomeUnknown.new("OrderSend", "request-1", CODES::UNAVAILABLE)
      @state.command_missing = 2
      assert_equal :COMPLETED, @service.resolve_outcome(lost).state
      @state.command_missing = 99
      assert_nil @service.resolve_outcome(lost, timeout: 1)
      @state.fail_all = CODES::PERMISSION_DENIED
      assert_same lost, refused { @service.resolve_outcome(lost, timeout: 1) }
      assert_equal 0, @state.count("OrderSend")
    end

    def test_a_refused_trade_is_an_ordinary_error
      @state.trade_failure = CODES::PERMISSION_DENIED
      @state.trade_detail = "API_KEY_READ_ONLY: no trading"
      e = refused { @sugar.sell_market("EURUSD", 1) }
      refute_kind_of SDK::TradeOutcomeUnknown, e
      assert_equal ["API_KEY_READ_ONLY", 1], [e.code, @state.count("OrderSend")]
      assert_equal @state.requests["OrderSend"].client_request_id, e.client_request_id
    end

    def test_orders_carry_exact_decimals_and_the_callers_request_id
      @service.order("eurusd", "buy", "limit", BigDecimal("1000.5"), price: BigDecimal("1.00001"), stop_loss: BigDecimal("0.00001"), client_request_id: "my-request-1")
      o = @state.requests["OrderSend"]
      assert_equal %w[7 buy limit 1000.5 1.00001 0.00001 my-request-1],
                   [o.symbol_id, o.side, o.type, o.quantity.value, o.price.value, o.stop_loss.value, o.client_request_id]
      assert_nil o.take_profit
    end

    def test_bad_orders_are_refused_before_anything_is_sent
      s = @service
      [
        -> { s.order("EURUSD", "long", "market", 1) }, -> { s.order("EURUSD", "buy", "later", 1) }, -> { s.order("EURUSD", "buy", "limit", 1) },
        -> { s.order("EURUSD", "buy", "market", 0) }, -> { s.order("EURUSD", "buy", "market", -1) }, -> { s.order("EURUSD", "buy", "market", BigDecimal("NaN")) },
        -> { s.order("EURUSD", "buy", "market", BigDecimal("Infinity")) }, -> { s.order("EURUSD", "buy", "market", 1, stoploss: 1) },
        -> { s.order("EURUSD", "buy", "market", 1, client_request_id: "short") },
        -> { s.order("EURUSD", "buy", "market", 1, client_request_id: "has spaces in it") },
        -> { s.order("EURUSD", "buy", "market", 1, client_request_id: "line-break\n") },
        -> { s.order("EURUSD", "buy", "market", 1, client_request_id: "x" * 101) },
        -> { @sugar.buy_limit("EURUSD", 1, nil) }, -> { @sugar.protect("p1") }, -> { @sugar.protect("", stop_loss: 1) },
        -> { @sugar.close("") }, -> { @sugar.close(nil) }, -> { @account.account_summary(connection_id: "c-1\n") }, -> { @account.get_command("OrderSend", "request-1", connection_id: "c 1") }, -> { @sugar.close("p1", 0) }, -> { @sugar.close("p1", -1) }, -> { @sugar.close("", 1) },
        -> { s.order("EURUSD", "buy", "market", 1, price: 1) }, -> { s.order("", "buy", "market", 1) }, -> { s.order(nil, "buy", "market", 1) },
        -> { s.order("EURUSD", "buy", "limit", 1, price: 0) }, -> { s.order("EURUSD", "buy", "limit", 1, price: BigDecimal("-1.1")) },
        -> { s.order("EURUSD", "buy", "limit", 1, price: 1, stop_loss: 0) }, -> { s.order("EURUSD", "buy", "limit", 1, price: 1, take_profit: -1) },
        -> { @sugar.protect("p1", stop_loss: 0) }, -> { @sugar.protect("p1", take_profit: -1) },
        -> { @sugar.clear_protection("") }, -> { @sugar.clear_protection("p1", stop_loss: false, take_profit: false) },
        -> { @account.order_send(PB::PlaceOrderRequest.new) }, -> { @account.order_cancel(PB::CancelOrderRequest.new) },
        -> { @account.order_modify(PB::ModifyOrderRequest.new) }, -> { @account.position_close(PB::ClosePositionRequest.new) },
        -> { @account.position_modify(PB::ModifyPositionRequest.new) }, -> { @account.connect("") }, -> { @account.connect(nil, "grant-1") },
        -> { @account.quote("") }, -> { @account.symbol_info("") }, -> { @account.get_command("OrderSend", "") },
        -> { @account.on_quotes([]) }, -> { @account.on_quotes(Array.new(21, "7")) }, -> { @account.on_quotes([""]) }, -> { @account.on_quotes(nil) }
      ].each { |bad| assert_raises(ArgumentError, &bad) }
      [
        -> { s.order("EURUSD", "buy", "market", 0.1) }, -> { s.order("EURUSD", "buy", "market", "1") }, -> { s.order("EURUSD", "buy", "market", 1r) },
        -> { s.order("EURUSD", "buy", "limit", 1, price: 1.1) }, -> { @sugar.protect("p1", stop_loss: 1.1) }, -> { @sugar.close("p1", 0.5) },
        -> { @account.order_send(PB::CancelOrderRequest.new) }, -> { @account.order_send(nil) }, -> { @sugar.close("p1", nil) },
        -> { @account.history(nil) }, -> { @account.bars(PB::HistoryRequest.new) }, -> { @account.required_margin(nil) }, -> { @account.authenticate(nil) },
        -> { PB::PlaceOrderRequest.new(quantity: 0.1) }, -> { PB::DecimalValue.new(value: 0.1) }
      ].each { |bad| assert_raises(TypeError, ArgumentError, &bad) }
      assert_equal "SYMBOL_NOT_FOUND", refused { s.order("NOPE", "buy", "market", 1) }.code
      assert_empty @state.calls.keys - ["Symbols"], "only the symbol list may be read"
      assert_instance_of SDK::EventStream, @account.on_quotes(Array.new(20, "7"))
    end

    def test_the_callers_request_is_not_changed
      request = PB::CancelOrderRequest.new(order_id: "o1")
      first = @account.order_cancel(request).client_request_id
      second = @account.order_cancel(request).client_request_id
      refute_equal first, second
      assert_equal "", request.client_request_id
      assert_equal 2, @state.count("OrderCancel")
    end

    def test_sugar_sends_what_its_name_says
      price = BigDecimal("1.1")
      { buy_market: %w[buy market], sell_market: %w[sell market], buy_limit: %w[buy limit], sell_limit: %w[sell limit],
        buy_stop: %w[buy stop], sell_stop: %w[sell stop] }.each do |name, (side, type)|
        type == "market" ? @sugar.public_send(name, "EURUSD", 1) : @sugar.public_send(name, "EURUSD", 1, price)
        o = @state.requests["OrderSend"]
        assert_equal [side, type, type == "market" ? nil : "1.1"], [o.side, o.type, o.price&.value]
      end
      @sugar.sell_stop("EURUSD", 10, price, take_profit: BigDecimal("1.01"), stop_loss: BigDecimal("1.2"))
      o = @state.requests["OrderSend"]
      assert_equal %w[1.01 1.2], [o.take_profit.value, o.stop_loss.value]
      assert_equal "EURUSD", SDK::TradeLockerSugar.new(@account).service.symbol("EURUSD").name
    end

    def test_protect_changes_only_what_was_given
      @sugar.protect("p1", take_profit: BigDecimal("1.2"))
      sent = @state.requests["PositionModify"]
      assert_equal ["p1", "1.2", nil], [sent.position_id, sent.take_profit.value.value, sent.stop_loss]
      @account.position_modify(PB::ModifyPositionRequest.new(position_id: "p1", stop_loss: PB::ProtectionChange.new(clear: true)))
      assert_equal true, @state.requests["PositionModify"].stop_loss.clear
    end

    def test_clear_protection_removes_what_was_asked
      @sugar.clear_protection("p1")
      sent = @state.requests["PositionModify"]
      assert_equal ["p1", :clear, true, :clear, true], [sent.position_id, sent.stop_loss.change, sent.stop_loss.clear, sent.take_profit.change, sent.take_profit.clear]
      @sugar.clear_protection("p1", take_profit: false)
      sent = @state.requests["PositionModify"]
      assert_equal [true, nil], [sent.stop_loss.clear, sent.take_profit]
      @sugar.clear_protection("p1", stop_loss: false)
      sent = @state.requests["PositionModify"]
      assert_equal [nil, true], [sent.stop_loss, sent.take_profit.clear]
    end

    def test_close_without_units_sends_the_size_of_the_position_as_it_is
      @sugar.close("p1")
      assert_equal ["p1", "1000.50"], [@state.requests["PositionClose"].position_id, @state.requests["PositionClose"].quantity.value]
      @sugar.close("p1", 500)
      assert_equal "500", @state.requests["PositionClose"].quantity.value
      assert_equal [1, 2], [@state.count("OpenedOrders"), @state.count("PositionClose")]
    end

    def test_close_of_an_unknown_position_sends_nothing
      e = refused { @sugar.close("nope") }
      assert_equal ["POSITION_NOT_FOUND", CODES::NOT_FOUND], [e.code, e.status_code]
      @state.positions = [["p1", "7", nil]]
      assert_equal "POSITION_QUANTITY_MISSING", refused { @sugar.close("p1") }.code
      result = @sugar.close_all[0]
      assert_equal ["p1", false, "POSITION_QUANTITY_MISSING"], [result.position_id, result.attempted, result.error.code]
      assert_equal 0, @state.count("PositionClose")
    end

    def test_a_rejected_trade_is_an_ordinary_command
      @state.trade_state = :REJECTED
      assert_equal :REJECTED, @sugar.buy_market("EURUSD", 1).state
      assert_equal %i[REJECTED REJECTED], @sugar.close_all.map { |r| r.command.state }
    end

    def test_close_all_stops_when_nobody_knows_what_happened
      assert_equal 2, @sugar.close_all.size
      assert_equal ["p2", "0.00000001"], [@state.requests["PositionClose"].position_id, @state.requests["PositionClose"].quantity.value]
      @state.trade_failure = CODES::UNAVAILABLE
      @state.reset
      results = @sugar.close_all
      assert_equal 1, @state.count("PositionClose")
      assert_equal [["p1", true, true], ["p2", false, false]], results.map { |r| [r.position_id, r.attempted, r.unknown?] }
      assert_kind_of SDK::TradeOutcomeUnknown, results[0].error
      assert_equal [@state.requests["PositionClose"].client_request_id, nil], results.map(&:client_request_id)
    end
  end

  class StreamTest < FakeServiceTest
    def test_a_stream_reconnects_when_the_service_is_briefly_away
      @state.fail_streams = 1
      lost = []
      seen = @account.on_quotes(["7"], on_reconnect: ->(r) { lost << [r.stream, r.code] }).first(3).map { |e| [e.sequence, e.quote.symbol_id] }
      assert_equal [[1, "7"], [1, "7"], [2, "7"]], seen
      assert_equal [2, [%w[OnQuotes SERVICE_STARTING]]], [@state.count("OnQuotes"), lost]
    end

    def test_a_stream_that_ends_normally_subscribes_again
      @state.end_streams = 2
      lost = []
      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      seen = @account.on_quotes("7", on_reconnect: ->(r) { lost << [r.code, r.error.status_name] }).first(4).map(&:sequence)
      assert_equal [1, 1, 1, 2], seen
      assert_equal [["STREAM_ENDED", "OK"]] * 2, lost
      assert_equal 3, @state.count("OnQuotes")
      assert_operator Process.clock_gettime(Process::CLOCK_MONOTONIC) - started, :>=, 1, "it must wait before it subscribes again"
    end

    def test_a_stream_reconnects_without_a_callback
      @state.fail_streams = 1
      @state.end_streams = 1
      assert_equal [1, 1, 2], @account.on_quotes("7").first(3).map(&:sequence)
    end

    def test_cancel_ends_the_wait_after_a_normal_end
      @state.end_streams = 1
      told = Queue.new
      stream = @account.on_quotes("7", on_reconnect: ->(e) { told << e })
      thread = background { stream.each { nil } }
      assert_equal "STREAM_ENDED", told.pop(timeout: 5).code
      stream.cancel
      assert thread.join(1), "the loop did not end"
      assert_equal 1, @state.count("OnQuotes")
    end

    def test_a_stream_stops_on_a_real_error
      e = refused { @account.on_trade { flunk } }
      assert_equal "INSUFFICIENT_FUNDS", e.code
      assert_kind_of GRPC::PermissionDenied, e.cause
      assert_equal 1, @state.count("OnTrade")
    end

    def test_leaving_the_loop_ends_the_stream_on_the_server
      seen = 0
      @account.on_account do
        seen += 1
        break if seen == 3
      end
      assert_equal [3, 1], [seen, @state.count("OnAccount")]
      assert @state.streams_ended.pop(timeout: 5)
      assert_equal [1, 2], @account.on_account.first(2).map(&:sequence)
      assert @state.streams_ended.pop(timeout: 5)
      assert_raises(ZeroDivisionError) { @account.on_account { 1 / 0 } }
      assert @state.streams_ended.pop(timeout: 5)
    end

    def test_cancel_from_another_thread_ends_the_loop_without_an_error
      stream = @account.on_account
      seen = 0
      thread = background { stream.each { seen += 1 } }
      wait_until { seen > 2 }
      refute_predicate stream, :cancelled?
      stream.cancel
      assert thread.join(5), "the loop did not end"
      assert_predicate stream, :cancelled?
      assert @state.streams_ended.pop(timeout: 5)
      assert_empty stream.to_a, "a cancelled stream does not start again"
      assert_equal 1, @state.count("OnAccount")
    end

    def test_cancel_ends_the_wait_before_a_reconnect
      @server.stop
      lost = Queue.new
      stream = @account.on_account(on_reconnect: ->(e) { lost << e })
      thread = background { stream.each { flunk } }
      assert_equal CODES::UNAVAILABLE, lost.pop(timeout: 10).error.status_code
      stream.cancel
      assert thread.join(1), "the loop did not end"
    end

    def test_closing_the_account_ends_its_streams
      seen = 0
      threads = Array.new(2) { background { @account.on_account { seen += 1 } } }
      wait_until { seen > 4 }
      @account.close
      threads.each { |thread| assert thread.join(5), "the loop did not end" }
      2.times { assert @state.streams_ended.pop(timeout: 5) }
    end

    def test_a_timeout_around_a_stream_stays_a_timeout
      assert_raises(Timeout::Error) { Timeout.timeout(0.3) { @account.on_account { nil } } }
      assert @state.streams_ended.pop(timeout: 5)
    end

    def test_an_enumerator_can_be_read_one_event_at_a_time
      stream = @account.on_account
      events = stream.each
      assert_equal [1, 2], [events.next.sequence, events.next.sequence]
      assert_raises(RuntimeError) { stream.first }
      stream.cancel
      assert_raises(StopIteration) { 100.times { events.next } }
    end

    def test_an_error_in_the_reconnect_callback_does_not_stop_the_stream
      @state.fail_streams = 1
      threads = []
      callback = lambda do |_|
        threads << Thread.current
        1 / 0
      end
      assert_equal [1, 1, 2], @account.on_quotes("7", on_reconnect: callback).first(3).map(&:sequence)
      assert_equal [Thread.current], threads
      assert_raises(TypeError) { @account.on_quotes("7", on_reconnect: "text") }
    end
  end

  class ValueTest < Minitest::Test
    def test_decimals_are_exact
      { BigDecimal("1000.50") => "1000.5", BigDecimal("1E+3") => "1000", BigDecimal("0.00001") => "0.00001", 1000 => "1000", 0 => "0", -5 => "-5",
        BigDecimal("-0.0") => "0", BigDecimal("100") => "100", BigDecimal("-1.10") => "-1.1",
        BigDecimal("1234567890123456789012345678901.23") => "1234567890123456789012345678901.23" }.each do |given, expected|
        assert_equal expected, SDK.dec(given).value
      end
      [1.5, "1", true, nil, 1r, 1i].each { |bad| assert_raises(TypeError) { SDK.dec(bad) } }
      %w[NaN Infinity -Infinity].each { |bad| assert_raises(ArgumentError) { SDK.dec(BigDecimal(bad)) } }
    end

    def test_a_missing_value_is_nil_not_zero
      assert_nil SDK.to_decimal(nil)
      assert_nil SDK.to_decimal(PB::AccountSummaryReply.new.equity)
      assert_equal 0, SDK.to_decimal(Fake.decimal("0"))
      assert_equal BigDecimal("1000"), SDK.to_decimal(Fake.decimal("1E+3"))
      ["abc", "NaN", "Infinity", "1_000", " 1", "1\n", "1.", ".5x"].each { |bad| assert_raises(ArgumentError) { SDK.to_decimal(Fake.decimal(bad)) } }
    end

    def test_the_channel_never_repeats_a_call_by_itself
      args = SDK::TradeLockerAccount.new("k").send(:channel_args)
      assert_equal [0, 1], [args["grpc.enable_retries"], args["grpc.service_config_disable_resolution"]]
      assert_equal [20_000, 10_000, 10_000], [args["grpc.keepalive_time_ms"], args["grpc.keepalive_timeout_ms"], args["grpc.http2.ping_timeout_ms"]]
    end
  end

  # The examples run from start to end against the fake service.
  class ExampleTest < FakeServiceTest
    %w[quickstart streaming low_level trading].each { |name| require_relative "../examples/#{name}" }

    def run_example(example, **options)
      sign_in
      old = $stdout
      $stdout = out = StringIO.new
      example.run(@account, **options)
      out.string
    ensure
      $stdout = old
    end

    def test_quickstart = assert_includes(run_example(Quickstart), "10000.12345678")

    def test_streaming
      output = run_example(Streaming, seconds: 0.5)
      assert_includes output, "not available / not available"
      assert_includes output, "stream ended"
    end

    def test_low_level = assert_includes(run_example(LowLevel), "fake")

    def test_trading_closes_what_it_opened
      @state.trade_state = :COMPLETED
      @state.positions = []
      @state.position_after_trade = %w[p9 7 600]
      output = run_example(Trading)
      assert_includes output, "position p9 has 600.0 units"
      assert_equal "600", @state.requests["PositionClose"].quantity.value
      assert_includes output, "close: COMPLETED"
      assert_includes output, "The position is closed."
      assert_equal "p9", @state.requests["PositionClose"].position_id
      assert_equal "p9", @state.requests["PositionModify"].position_id
    end

    def test_trading_warns_when_no_position_is_found
      @state.trade_state = :COMPLETED
      @state.positions = []
      output = run_example(Trading)
      assert_includes output, "WARNING"
      assert_equal [0, 0], [@state.count("PositionClose"), @state.count("PositionModify")]
    end

    def accounts(*live) = live.each_with_index.map { |l, i| PB::ProviderAccount.new(account_id: i.to_s, account_number: "10#{i}", name: "n", currency: "USD", live: l) }

    def choose(list, answer)
      old = [$stdin, $stdout, $stderr]
      $stdin = StringIO.new("#{answer}\n")
      $stdout = StringIO.new
      $stderr = StringIO.new
      SignIn.choose(list)&.account_id
    rescue SystemExit
      $stderr.string
    ensure
      $stdin, $stdout, $stderr = old
    end

    def test_the_examples_let_the_user_choose_and_refuse_live_accounts
      assert_equal "1", choose(accounts(false, false), "101")
      assert_includes choose(accounts(false, true), "101"), "live"
      assert_includes choose(accounts(false), "999"), "not one of"
      assert_includes choose([], ""), "no account"
    end

    def test_trading_stops_when_there_is_a_position_already
      @state.positions = [%w[old 7 5000]]
      assert_includes run_example(Trading), "Nothing was bought"
      assert_equal 0, @state.count("OrderSend")
    end

    def trading(**fake)
      @state.trade_state = :COMPLETED
      @state.positions = []
      @state.position_after_trade = %w[p9 7 600]
      fake.each { |name, value| @state.public_send("#{name}=", value) }
      run_example(Trading)
    end

    def test_trading_closes_when_the_price_cannot_be_read
      output = trading(fail_quotes: 9)
      assert_includes output, "protect: RATE_LIMITED"
      assert_includes output, "The position is closed."
      refute_includes output, "WARNING"
    end

    def test_trading_warns_when_the_close_fails
      @state.define_singleton_method(:trade) do |operation, request, call|
        raise GRPC::PermissionDenied, "INSUFFICIENT_FUNDS: no" if operation == "PositionClose"

        super(operation, request, call)
      end
      output = trading
      assert_includes output, "WARNING: position p9 may still be open"
    end

    def test_trading_never_sends_a_close_again
      @state.define_singleton_method(:trade) do |operation, request, call|
        arrived(operation, request, call) if operation == "PositionClose"
        raise GRPC::Unavailable, "" if operation == "PositionClose"

        super(operation, request, call)
      end
      output = trading(command_state: :EXECUTION_UNKNOWN)
      assert_includes output, "WARNING: position p9 may still be open"
      assert_equal 1, @state.count("PositionClose")
    end

    def test_trading_closes_once_when_it_is_stopped_after_the_buy
      account = @account
      account.define_singleton_method(:quote) { |*, **| raise Interrupt, "Ctrl+C" }
      old = $stdout
      $stdout = out = StringIO.new
      sign_in
      @state.trade_state = :COMPLETED
      @state.positions = []
      @state.position_after_trade = %w[p9 7 600]
      stopped = begin
        Trading.run(account)
      rescue Interrupt => e
        e
      end
      assert_kind_of Interrupt, stopped
      assert_includes out.string, "The position is closed."
      assert_equal 1, @state.count("PositionClose")
    ensure
      $stdout = old
    end

    def test_trading_buys_nothing_after_a_stop
      sign_in
      @state.positions = []
      reads = 0
      @account.define_singleton_method(:opened_orders) do |**options|
        raise Interrupt if (reads += 1) == 2 # inside buy_market_and_wait, before the order

        super(**options)
      end
      old = $stdout
      $stdout = out = StringIO.new
      assert_kind_of(Interrupt, begin
        Trading.run(@account)
      rescue Interrupt => e
        e
      end)
      assert_equal 0, @state.count("OrderSend")
      refute_includes out.string, "WARNING"
    ensure
      $stdout = old
    end

    # | head, | tee that was stopped, a closed terminal
    class BrokenPipe < StringIO
      def write(*) = raise(Errno::EPIPE)
    end

    def test_trading_closes_and_disconnects_when_the_output_is_gone
      @state.trade_state = :COMPLETED
      @state.positions = []
      @state.position_after_trade = %w[p9 7 600]
      sign_in
      old = [$stdout, $stderr]
      $stdout = BrokenPipe.new
      $stderr = BrokenPipe.new
      Trading.run(@account)
      SignIn.disconnect(@account)
      assert_equal [1, 1], [@state.count("OrderSend"), @state.count("PositionClose")]
      assert_empty @state.positions
      assert_empty @account.connection_ids
    ensure
      $stdout, $stderr = old
    end

    def test_trading_warns_when_it_is_stopped_while_buying
      @state.trade_delay = 1
      @state.positions = []
      old = $stdout
      $stdout = out = StringIO.new
      sign_in
      thread = background { Trading.run(@account) }
      @state.started.pop(timeout: 5)
      thread.raise(Interrupt)
      assert_kind_of(Interrupt, begin
        thread.value
      rescue Interrupt => e
        e
      end)
      assert_includes out.string, "WARNING: a position may still be open"
    ensure
      $stdout = old
    end

    def test_the_examples_always_disconnect
      ENV["MRPC_GRPC_SERVER"] = @server.address
      ENV["TRADELOCKER_ACCOUNT_NUMBER"] = "1001"
      ENV["TRADELOCKER_EMAIL"] = ENV["TRADELOCKER_PASSWORD"] = ENV["TRADELOCKER_SERVER"] = "x"
      old = $stdout
      $stdout = StringIO.new
      SignIn.main { nil }
      ended = begin
        SignIn.main { raise Interrupt }
      rescue SystemExit, Interrupt => e
        e # an Interrupt must fail this test, not end the whole run
      end
      assert_instance_of SystemExit, ended
      assert_equal 130, ended.status
      assert_includes $stdout.string, "Stopped."
      assert_raises(ZeroDivisionError) { SignIn.main { 1 / 0 } }
      assert_equal [3, 3], [@state.count("Connect"), @state.count("Disconnect")]
      assert_equal @state.connects.last, @state.metadata["Disconnect"]["id"]
    ensure
      $stdout = old
      %w[MRPC_GRPC_SERVER TRADELOCKER_ACCOUNT_NUMBER CTRADER_ACCESS_TOKEN TRADELOCKER_EMAIL TRADELOCKER_PASSWORD TRADELOCKER_SERVER].each { |name| ENV.delete(name) }
    end

    def test_trading_does_not_send_a_lost_order_again
      @state.trade_failure = CODES::UNAVAILABLE
      @state.positions = []
      output = run_example(Trading)
      assert_includes output, "outcome of OrderSend: COMPLETED"
      assert_includes output, "WARNING: a position may still be open"
      assert_equal [1, 0, 0], [@state.count("OrderSend"), @state.count("PositionClose"), @state.count("PositionModify")]
    end

    # The answer of the buy is lost. Somebody else's position must be left alone, also when its size is the same.
    def test_trading_touches_only_its_own_position_after_a_lost_answer
      [[%w[other 7 1000], 0, "WARNING: a position may still be open"], [%w[p9 7 1500], 1, "The position is closed."]].each do |position, closes, text|
        @state.reset
        @state.positions = []
        @state.define_singleton_method(:trade) do |operation, request, call|
          if operation == "OrderSend"
            arrived(operation, request, call)
            self.positions = [position]
            raise GRPC::Unavailable, ""
          end
          self.positions = []
          super(operation, request, call)
        end
        output = run_example(Trading)
        assert_includes output, text
        assert_equal [closes, 0], [@state.count("PositionClose"), @state.count("PositionModify")]
        assert_equal "1000", @state.requests["PositionClose"].quantity.value if closes == 1
      end
    end
  end
end
