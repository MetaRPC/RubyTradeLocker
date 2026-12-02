# frozen_string_literal: true

# Version 3 of the rules: reused connection ids, reused request ids, clean-up, secrets in printed objects, limits, slow loops.
require_relative "test_rules"
require "json"
require "logger"
require "open3"
require "pp"
require "yaml"

module TradeLockerTests
  class ReusedIdTest < FakeServiceTest
    def setup
      super
      @fixed = SDK::TradeLockerAccount.new("key-1", grpc_server: @server.address, id: GUID)
      @fixed.authenticate(PB::AuthenticationRequest.new)
      @fixed.connect("42")
      @fixed_sugar = SDK::TradeLockerSugar.new(@fixed)
    end

    def teardown
      @fixed.close
      super
    end

    def other_account
      @fixed.disconnect
      @state.symbols_of = Hash.new([%w[41 EURUSD], %w[7 XAUUSD]])
      @fixed.connect("43")
    end

    def test_the_symbol_list_is_dropped_on_disconnect_and_connect
      @fixed_sugar.buy_market("EURUSD", 1)
      assert_equal "7", @state.requests["OrderSend"].symbol_id
      other_account
      @fixed_sugar.buy_market("EURUSD", 1)
      assert_equal "41", @state.requests["OrderSend"].symbol_id
      @state.symbols_of = Hash.new([%w[51 EURUSD]])
      @fixed.connect("43")
      assert_equal "51", @fixed_sugar.service.symbol("EURUSD").id, "a list lives for one Connect"
    end

    def test_a_list_that_was_being_read_during_a_connect_is_not_kept
      @state.symbols_delay = 0.4
      thread = background { @fixed_sugar.service.symbol("EURUSD") }
      wait_until { @state.count("Symbols") == 1 }
      other_account
      @state.symbols_delay = 0
      begin
        thread.value
      rescue SDK::ApiException
        nil
      end
      assert_equal "41", @fixed_sugar.service.symbol("EURUSD").id
    end

    def test_an_order_in_preparation_does_not_reach_another_account
      @state.symbols_delay = 0.6
      thread = background { @fixed_sugar.buy_market("EURUSD", 1) }
      wait_until { @state.count("Symbols") == 1 }
      other_account
      assert_equal "CONNECTION_REPLACED", refused { thread.value }.code
      assert_equal 0, @state.count("OrderSend")
    end

    def test_a_stream_ends_when_its_id_belongs_to_another_account
      stream = @fixed.on_quotes("7")
      seen = Queue.new
      thread = background { stream.each { seen << true } }
      seen.pop(timeout: 5)
      other_account
      assert_equal "CONNECTION_REPLACED", refused { flunk "the stream went on" unless thread.join(10) }.code
      made_before = @fixed.on_quotes("7")
      @fixed.disconnect
      @fixed.connect("44")
      assert_equal "CONNECTION_REPLACED", refused { made_before.first }.code
    end

    # Until the answer of Connect is there, nobody knows whose the id is.
    def test_nothing_is_sent_while_a_connect_to_another_account_is_on_its_way
      old = @fixed.lease
      stream = @fixed.on_quotes("7")
      seen = Queue.new
      streaming = background { stream.each { seen << true } }
      seen.pop(timeout: 5)
      @fixed.disconnect
      @state.define_singleton_method(:saw) do |method, request, call|
        super(method, request, call)
        sleep(1) if method == "Connect"
      end
      thread = background { @fixed.connect("43") }
      wait_until { @state.count("Connect") == 2 }
      order = PB::PlaceOrderRequest.new(symbol_id: "7", side: "buy", type: "market", quantity: SDK.dec(1))
      [-> { @fixed.order_send(order, connection_id: old) }, -> { @fixed.account_summary(connection_id: old) }, -> { @fixed.on_quotes("7", connection_id: old).first }].each do |call|
        assert_equal "CONNECTION_REPLACED", refused(&call).code
      end
      assert_equal 0, @state.count("OrderSend")
      thread.value
      assert_equal "CONNECTION_REPLACED", refused { @fixed.order_send(order, connection_id: old) }.code
      assert_equal "CONNECTION_REPLACED", refused { flunk "the stream went on" unless streaming.join(10) }.code
      assert_equal :SUBMITTED, @fixed.order_send(order).state
    end

    def test_nothing_is_sent_after_a_connect_to_another_account_got_lost
      old = @fixed.lease
      @fixed.disconnect
      @state.connect_failure = [CODES::UNAVAILABLE, ""]
      refused { @fixed.connect("43") }
      [old, nil].each do |connection|
        e = refused { @fixed.order_send(PB::PlaceOrderRequest.new(symbol_id: "7", side: "buy", type: "market", quantity: SDK.dec(1)), connection_id: connection) }
        assert_equal "CONNECTION_REPLACED", e.code
      end
      assert_equal "CONNECTION_REPLACED", refused { @fixed_sugar.buy_market("EURUSD", 1) }.code
      assert_equal 0, @state.count("OrderSend")
      assert_equal :COMPLETED, @fixed.get_command("OrderSend", "request-1").state, "asking about a trade is always possible"
      @state.connect_failure = nil
      @fixed.connect("43")
      assert_equal :SUBMITTED, @fixed_sugar.buy_market("EURUSD", 1).state
      assert_equal "CONNECTION_REPLACED", refused { @fixed.account_summary(connection_id: old) }.code
    end

    def test_a_refused_connect_to_another_account_changes_nothing
      stream = @fixed.on_quotes("7")
      seen = Queue.new
      thread = background { stream.each { seen << true } }
      seen.pop(timeout: 5)
      old = @fixed.lease
      @state.connect_failure = [CODES::ALREADY_EXISTS, "CONNECTION_ID_IN_USE: x"]
      refused { @fixed.connect("43") }
      assert_equal "USD", @fixed.account_summary(connection_id: old).currency
      seen.clear
      assert seen.pop(timeout: 5), "the stream goes on"
      stream.cancel
      thread.value
    end

    def test_a_connection_that_was_taken_over_is_closed_by_disconnect_all
      @state.token_account = "42"
      other = SDK::TradeLockerAccount.new("key-1", grpc_server: @server.address, id: GUID)
      assert_empty other.connection_ids
      stream = other.on_quotes("7")
      assert_empty other.connection_ids, "nothing was sent yet"
      seen = Queue.new
      thread = background { stream.each { seen << true } }
      seen.pop(timeout: 5)
      assert_equal [GUID], other.connection_ids
      other.connect_by_token
      assert_equal [GUID], other.connection_ids
      other.authenticate(PB::AuthenticationRequest.new)
      other.connect("42")
      seen.clear
      assert seen.pop(timeout: 5), "the same account: the stream goes on"
      stream.cancel
      thread.value
      @state.disconnects.clear
      assert_empty other.disconnect_all
      assert_equal [GUID], @state.disconnects
      third = SDK::TradeLockerAccount.new("key-1", grpc_server: @server.address, id: GUID)
      third.disconnect_all
      assert_equal [GUID, GUID], @state.disconnects, "the current id is tried as well"
    ensure
      other&.close
      third&.close
    end

    def test_connect_by_token_tells_when_the_id_belongs_to_another_account
      old = @fixed.lease
      @state.token_account = "99"
      @fixed.connect_by_token
      assert_equal "CONNECTION_REPLACED", refused { @fixed.account_summary(connection_id: old) }.code
    end

    def test_the_same_account_again_goes_on
      stream = @fixed.on_quotes("7")
      seen = Queue.new
      thread = background { stream.each { seen << true } }
      seen.pop(timeout: 5)
      @fixed.connect("42")
      seen.clear
      assert seen.pop(timeout: 5), "the stream goes on"
      stream.cancel
      thread.value
    end
  end

  class RequestIdTest < FakeServiceTest
    def two_connections
      @account.authenticate(PB::AuthenticationRequest.new)
      @one = @account.connect("42").id
      @first = @service.order("EURUSD", "buy", "market", 1, client_request_id: "signal-0001")
      @two = @account.connect("43").id
      @second = @service.order("EURUSD", "buy", "market", 1, client_request_id: "signal-0001")
    end

    def asked = @state.metadata["GetCommand"]["id"]

    def test_a_command_knows_its_connection
      two_connections
      assert_equal [@one, @two], [@account.connection_of(@first), @account.connection_of(@second)]
      @service.wait_for_result(@first)
      assert_equal @one, asked
      again = @service.wait_for_result(@second)
      assert_equal @two, asked
      GC.start
      assert_equal @two, @account.connection_of(again), "also the answer of get_command"
      @service.resolve_outcome(PB::Command.new(operation: "OrderSend", client_request_id: "signal-0001"), connection_id: @one)
      assert_equal @one, asked
    end

    def test_an_ambiguous_request_id_is_never_guessed
      two_connections
      copy = PB::Command.decode(PB::Command.encode(@first))
      lost = SDK::TradeOutcomeUnknown.new("OrderSend", "signal-0001", CODES::UNAVAILABLE)
      [-> { @service.wait_for_result("OrderSend", "signal-0001") }, -> { @service.wait_for_result(copy) }, -> { @service.resolve_outcome(copy) },
       -> { @service.resolve_outcome(lost) }, -> { @account.get_command("OrderSend", "signal-0001") }, -> { @account.connection_of("OrderSend", "signal-0001") }].each do |call|
        e = refused(&call)
        assert_equal %w[AMBIGUOUS_REQUEST_ID signal-0001], [e.code, e.client_request_id]
      end
      assert_equal 0, @state.count("GetCommand")
      lost.connection_id = @two
      @service.resolve_outcome(lost)
      assert_equal @two, asked
      assert_equal :COMPLETED, @service.wait_for_result("PositionClose", "signal-0001").state, "another operation is not ambiguous"
    end
  end

  class CleanUpTest < FakeServiceTest
    def connections(count)
      @account.authenticate(PB::AuthenticationRequest.new)
      Array.new(count) { |i| @account.connect("4#{i}").id }
    end

    def test_disconnect_all_goes_on_after_errors
      a, b, c = connections(3)
      @state.disconnect_unknown = a
      @state.disconnect_broken = b
      assert_equal [b], @account.disconnect_all
      assert_equal [[a, b, c].sort, [b]], [@state.disconnects.sort, @account.connection_ids]
      @state.disconnect_broken = nil
      assert_empty @account.disconnect_all
      assert_empty @account.connection_ids
      connections(1)
      @account.close
      assert_equal 1, @account.disconnect_all.size, "a closed object cannot disconnect, and says so"
    end

    def test_disconnect_works_in_a_thread_that_is_being_stopped
      connections(4)
      ids = @account.connection_ids
      running = Queue.new
      leave = [->(t) { t.kill }, ->(t) { t.raise(Interrupt) }, ->(t) { t.raise(IOError) }]
      leave.each_with_index do |stop, i|
        thread = background do
          running << true
          sleep
        ensure
          @account.disconnect(ids[i])
        end
        running.pop(timeout: 5)
        sleep(0.05)
        stop.call(thread)
        begin
          thread.join(5)
        rescue Interrupt, IOError
          nil
        end
      end
      assert_equal ids.first(3), @state.disconnects
      slow = Module.new { def saw(method, *) = method == "Disconnect" ? (sleep(0.6); super) : super }
      @state.singleton_class.prepend(slow)
      assert_raises(Timeout::Error) { Timeout.timeout(0.2) { @account.disconnect_all } }
      assert_empty @account.connection_ids, "the time limit of the caller comes after the disconnect"
    end

    def stop_during_connect(stop)
      @account.authenticate(PB::AuthenticationRequest.new)
      @state.really_open = []
      @state.connect_delay = 1
      thread = background { stop == :timeout ? Timeout.timeout(0.3) { @account.connect("42") } : @account.connect("42") }
      wait_until { @state.count("Connect") == 1 }
      thread.raise(stop) unless stop == :timeout
      assert_kind_of(stop == :timeout ? Timeout::Error : stop, begin
        thread.value
      rescue Exception => e # rubocop:disable Lint/RescueException
        e
      end)
    end

    def test_disconnect_never_overtakes_a_connect
      [:timeout, Interrupt, IOError].each do |stop|
        stop_during_connect(stop)
        assert_equal 1, @account.connection_ids.size
        assert_empty @account.disconnect_all
        assert_equal %w[connected disconnect], [@state.events.pop(timeout: 1), @state.events.pop(timeout: 1)]
        assert_equal [[], []], [@state.really_open, @account.connection_ids]
        @state.reset
      end
      stop_during_connect(:timeout)
      @account.disconnect(@account.connection_ids[0])
      assert_empty @state.really_open
    end

    def test_a_stopped_connect_is_opened_by_the_next_one
      stop_during_connect(:timeout)
      @state.connect_delay = 0
      first = @account.connection_ids[0]
      assert_equal first, @account.connect("42").id
      assert_equal [[first], 1], [@account.connection_ids, @state.connects.uniq.size]
      refute_equal first, @account.connect("42").id
    end

    def test_a_connection_that_opens_after_an_unclear_connect_is_still_closed
      @account.authenticate(PB::AuthenticationRequest.new)
      @state.really_open = []
      @state.connect_failure = [CODES::UNAVAILABLE, ""]
      lost = refused { @account.connect("42") }.connection_id
      late = background do
        sleep(1.5)
        @state.really_open << lost
      end
      assert_empty @account.disconnect_all
      late.join
      assert_empty @state.really_open
      assert_operator @state.count("Disconnect"), :>=, 3
    end

    def test_not_found_after_an_unclear_connect_is_believed_after_a_while
      @account.authenticate(PB::AuthenticationRequest.new)
      @state.really_open = []
      @state.connect_failure = [CODES::DEADLINE_EXCEEDED, ""]
      lost = refused { @account.connect("42") }.connection_id
      started = Time.now
      thread = background { @account.disconnect_all }
      wait_until { @state.count("Disconnect") >= 2 }
      assert_equal [lost], @account.connection_ids, "not believed yet"
      assert_equal [], thread.value
      assert_operator Time.now - started, :>=, 5
      assert_empty @account.connection_ids
      started = Time.now
      @account.disconnect_all
      assert_operator Time.now - started, :<, 1, "a clear not found is believed at once"
    end

    def test_a_second_stop_does_not_cut_off_the_clean_up
      connections(3)
      @state.define_singleton_method(:saw) do |method, request, call|
        sleep(0.8) if method == "Disconnect"
        super(method, request, call)
      end
      started = Time.now
      thread = background { @account.disconnect_all }
      3.times do
        sleep(0.1)
        thread.raise(Interrupt)
      end
      assert_kind_of(Interrupt, begin
        thread.value
      rescue Interrupt => e
        e
      end)
      assert_empty @account.connection_ids
      assert_operator Time.now - started, :<, 2, "all at the same time"
    end

    def test_disconnect_has_a_short_limit
      connections(1)
      @state.define_singleton_method(:saw) { |method, *| sleep(3) if method == "Disconnect" }
      @account.call_timeout = 0.5
      started = Time.now
      assert_equal 1, @account.disconnect_all.size
      assert_operator Time.now - started, :<, 2.5
    end

    def test_a_refused_second_try_does_not_forget_a_lost_connect
      @account.authenticate(PB::AuthenticationRequest.new)
      @state.connect_failure = [CODES::UNAVAILABLE, ""]
      lost = refused { @account.connect("42") }.connection_id
      @state.connect_failure = [CODES::RESOURCE_EXHAUSTED, "AUTHORITY_BUSY: wait"]
      e = refused { @account.connect("42") }
      assert_equal [lost, [lost]], [e.connection_id, @account.connection_ids]
      @state.connect_failure = nil
      @account.authenticate(PB::AuthenticationRequest.new)
      assert_equal lost, @account.connect("42").id, "the next connect to this account uses it"
      @state.connect_failure = [CODES::ALREADY_EXISTS, "CONNECTION_ID_IN_USE: x"]
      fresh = refused { @account.connect("43") }
      refute_includes @account.connection_ids, fresh.connection_id
    end

    def test_an_id_that_is_in_use_is_not_tried_for_ever
      @account.authenticate(PB::AuthenticationRequest.new)
      @state.connect_failure = [CODES::UNAVAILABLE, ""]
      lost = refused { @account.connect("42") }.connection_id
      @state.connect_failure = [CODES::ALREADY_EXISTS, "CONNECTION_ID_IN_USE: x"]
      refused { @account.connect("42") }
      @state.connect_failure = nil
      refute_equal lost, @account.connect("42").id
      assert_includes @account.connection_ids, lost
    end
  end

  class SecretTest < FakeServiceTest
    def test_json_yaml_and_logs_never_show_secrets
      sign_in
      @service.symbol("EURUSD")
      log = StringIO.new
      logger = Logger.new(log)
      objects = [@account, @service, @sugar, @account.on_account, @account.lease]
      objects.each do |object|
        logger.info(object)
        texts = [object.to_json, JSON.generate({ "x" => object }), JSON.pretty_generate([object]), object.as_json.inspect, YAML.dump(object), YAML.dump([object]), log.string, format("%p %s", object, object)]
        texts.each { |text| refute_match(/key-1|grant-1|secret-state|#{@account.id}/, text, object.class) }
      end
    end

    def test_printing_never_shows_the_key_or_the_connection_id
      sign_in
      @sugar.buy_market("EURUSD", 1)
      stream = @account.on_account
      stream.first
      running = @account.on_account
      seen = Queue.new
      thread = background { running.each { seen << true } }
      seen.pop(timeout: 5)
      @state.trade_failure = CODES::UNAVAILABLE
      lost = refused(SDK::TradeOutcomeUnknown) { @sugar.buy_market("EURUSD", 1) }
      refusal = begin
        @state.fail_all = CODES::PERMISSION_DENIED
        @account.symbols
      rescue SDK::ApiException => e
        e
      end
      holder = Struct.new(:a, :b, :c, :d).new(@account, @service, @sugar, running)
      [@account, @service, @sugar, stream, running, lost, refusal, holder, @account.lease, [@service], { x: stream }].each do |object|
        text = [object.inspect, object.to_s, object.pretty_inspect, (object.full_message if object.is_a?(Exception))].join(" ")
        refute_match(/key-1|grant-1|#{@account.id}/, text, object.class)
      end
      running.cancel
      thread.join(5)
      leftovers = running.instance_variables.map { |name| running.instance_variable_get(name) }
      assert_nil leftovers.find { |x| x.is_a?(GRPC::ActiveCall::Operation) }
    end

    def test_a_key_that_cannot_be_sent_is_refused_without_showing_it
      ["se cret", "sec\nret", "sécret", "x\u0000y"].each do |key|
        e = assert_raises(ArgumentError) { SDK::TradeLockerAccount.new(key) }
        refute_includes e.message, key
      end
    end
  end

  class LimitTest < FakeServiceTest
    BAD = [0, -1, Float::INFINITY, Float::NAN, 1e9, "5", nil].freeze

    def test_options_are_checked
      BAD.each do |bad|
        assert_raises(ArgumentError) { @account.call_timeout = bad }
        assert_raises(ArgumentError) { @account.stream_silence = bad }
        assert_raises(ArgumentError) { SDK::TradeLockerAccount.new("k", call_timeout: bad) }
      end
      command = PB::Command.new(operation: "OrderSend", client_request_id: "request-1")
      lost = SDK::TradeOutcomeUnknown.new("OrderSend", "request-1", CODES::UNAVAILABLE)
      (BAD - [0]).each do |bad|
        assert_raises(ArgumentError) { @service.wait_for_result(command, timeout: bad) }
        assert_raises(ArgumentError) { @service.resolve_outcome(lost, timeout: bad) }
        assert_raises(ArgumentError) { @sugar.buy_market_and_wait("EURUSD", 1, timeout: bad) }
      end
      assert_empty @state.calls
      assert_equal 60, @account.call_timeout = 60
    end

    def test_a_read_with_its_tries_stays_inside_the_limit
      @state.fail_all = CODES::UNAVAILABLE
      @account.call_timeout = 0.3
      started = Time.now
      refused { @account.symbols }
      assert_operator Time.now - started, :<, 0.6
    end
  end

  class SlowLoopTest < FakeServiceTest
    def test_a_slow_loop_gets_the_newest_list
      numbers = []
      @account.on_account.each do |event|
        numbers << event.sequence
        sleep(0.5)
        break if numbers.size == 3
      end
      assert_operator numbers[1] - numbers[0], :>, 5, "old ones are left out"
      assert_operator numbers[2] - numbers[1], :>, 5
    end

    def test_the_newest_price_of_every_symbol_is_kept
      buffer = SDK.module_eval("EventBuffer", __FILE__, __LINE__).new
      [["a", 1], ["b", 2], ["a", 3], ["c", 4], ["b", 5]].each { |key, value| assert buffer.push(key, value) }
      assert_equal [3, 5, 4], Array.new(3) { buffer.pop(0.1) }
      assert_equal "TIMEOUT", buffer.pop(0.05).equal?(buffer.class::TIMEOUT) ? "TIMEOUT" : "?"
      buffer.push("a", 1)
      buffer.close
      assert_same buffer.class::CLOSED, buffer.pop(1)
      refute buffer.push("a", 2)
    end

    def test_an_error_does_not_overtake_the_last_event
      @state.stream_failure = nil
      @state.fail_streams = 1
      told = []
      seen = []
      @account.on_quotes("7", on_reconnect: ->(r) { told << [seen.size, r.code] }).each do |e|
        seen << e.sequence
        sleep(0.3)
        break if seen.size == 2
      end
      assert_equal [[1, "SERVICE_STARTING"]], told
    end
  end

  class ThreadRuleTest < FakeServiceTest
    # One handled SDK error must not hit the main thread, also when the program asks Ruby to pass on the errors of threads.
    def test_a_handled_error_stays_in_its_thread
      @state.trade_delay = 1
      @state.fail_all = CODES::INVALID_ARGUMENT
      lib = File.expand_path("../lib/metarpc_tradelocker", __dir__)
      # Its main thread sends an order meanwhile. The errors of the other thread must not be taken for its answer.
      out, = Open3.capture2e(RbConfig.ruby, "-r", lib, "-e", <<~'RUBY', @server.address)
        sdk = MetaRPC::TradeLocker
        Thread.abort_on_exception = true
        account = sdk::TradeLockerAccount.new("key-1", grpc_server: ARGV[0])
        handled = 0
        thread = Thread.new do
          6.times do
            account.symbol_info("nope")
          rescue sdk::ApiException
            handled += 1
          end
        end
        order = sdk::PB::PlaceOrderRequest.new(symbol_id: "7", side: "buy", type: "market", quantity: sdk.dec(1))
        puts "ANSWER #{account.order_send(order).state}"
        thread.join
        sleep(0.2)
        puts "HANDLED #{handled}"
      RUBY
      assert_includes out, "ANSWER SUBMITTED"
      assert_includes out, "HANDLED 6"
      assert_equal 1, @state.count("OrderSend")
    end

    def test_an_error_from_another_thread_is_not_taken_for_an_answer
      @state.trade_delay = 1
      thread = background { TRADES["OrderSend"].call(@account) }
      @state.started.pop(timeout: 5)
      thread.raise(GRPC::InvalidArgument.new("API_X: from somewhere else"))
      e = refused(SDK::TradeOutcomeUnknown) { thread.value }
      assert_equal [CODES::CANCELLED, 1], [e.status_code, @state.count("OrderSend")]
    end

    def test_cancel_works_in_a_signal_handler
      stream = @account.on_account
      old = Signal.trap("INT") { stream.cancel }
      seen = 0
      thread = Thread.new do
        Thread.pass until seen > 1
        Process.kill("INT", Process.pid)
      end
      stream.each { seen += 1 }
      thread.join
      assert_predicate stream, :cancelled?
    ensure
      Signal.trap("INT", old || "DEFAULT")
    end

    def test_one_object_works_from_many_threads
      threads = Array.new(10) { |i| background { i.even? ? @account.symbols.instruments.size : @sugar.buy_market("EURUSD", 1).state } }
      assert_equal [1, :SUBMITTED], threads.map(&:value).uniq
    end

    def test_another_process_gets_a_clear_error_before_anything_is_sent
      @account.instance_variable_set(:@process, -1)
      assert_includes assert_raises(SDK::ClosedError) { TRADES["OrderSend"].call(@account) }.message, "another process"
      assert_empty @state.calls
      @account.instance_variable_set(:@process, Process.pid)
    end

    def test_errors_can_be_copied_to_another_process
      lost = SDK::TradeOutcomeUnknown.new("OrderSend", "request-1", CODES::UNAVAILABLE, "c-1", by_caller: true)
      lost.results = [SDK::CloseResult.new("p1", "request-2", true, PB::Command.new(state: :COMPLETED, order_id: "o"), SDK::ApiException.new("A_CODE", "text", 7)),
                      SDK::MarketResult.new(PB::Command.new(state: :SUBMITTED), PB::Position.new(id: "p", quantity: SDK.dec(5)), :new, BigDecimal(5), [], [], true, nil)]
      [Marshal.load(Marshal.dump(lost)), lost.dup, lost.clone].each do |copy|
        assert_equal [lost.message, "TRADE_OUTCOME_UNKNOWN", "OrderSend", "request-1", "c-1", CODES::UNAVAILABLE, true],
                     [copy.message, copy.code, copy.operation, copy.client_request_id, copy.connection_id, copy.status_code, copy.by_caller?]
        assert_equal [:COMPLETED, "A_CODE", 5], [copy.results[0].command.state, copy.results[0].error.code, copy.results[1].size]
      end
    end
  end

  # Real signals, sent to a program of its own.
  class SignalTest < FakeServiceTest
    PROGRAM = <<~'RUBY'
      $stdout.sync = true
      sdk = MetaRPC::TradeLocker
      account = sdk::TradeLockerAccount.new("key-1", grpc_server: ARGV[0])
      sugar = sdk::TradeLockerSugar.new(account)
      Signal.trap("TERM") { exit(5) } if ARGV[1] == "exit"
      Thread.new do
        sleep(4)
        ARGV[1] == "exit" ? Thread.main.raise(SystemExit.new(5)) : Process.kill(ARGV[1], Process.pid)
      end
      begin
        3.times do
          case ARGV[2]
          when "wait" then sugar.buy_market_and_wait("EURUSD", 1)
          when "close" then sugar.close_all and sugar.buy_market("EURUSD", 1)
          else sugar.buy_market("EURUSD", 1)
          end
        rescue => e
          puts "RESCUED #{e.class}"
        end
        puts "NOT STOPPED"
      rescue sdk::StoppedTrade => e
        puts "STOPPED #{e.class} #{e.trade_outcome.client_request_id.size} #{e.trade_outcome.results.inspect.size > 3}"
      ensure
        puts "CLEANED UP"
        $stdout.flush
        exit!(0)
      end
    RUBY

    %w[INT exit].product(%w[wait close send]).each do |signal, what|
      define_method("test_#{signal}_stops_the_loop_during_#{what}") do
        @state.commands = [:SUBMITTED] * 999
        @state.trade_delay = what == "wait" ? 0 : 12
        lib = File.expand_path("../lib/metarpc_tradelocker", __dir__)
        out, = Open3.capture2e(RbConfig.ruby, "-r", lib, "-e", PROGRAM, @server.address, signal, what)
        assert_match(/STOPPED (Interrupt|SystemExit) 32/, out)
        assert_includes out, "CLEANED UP"
        refute_match(/NOT STOPPED|RESCUED/, out)
        assert_equal what == "close" ? [1, 0] : [0, 1], [@state.count("PositionClose"), @state.count("OrderSend")]
      end
    end
  end
end
