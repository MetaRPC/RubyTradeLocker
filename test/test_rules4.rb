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

  # A stop of the trading example while it protects its position. The service does one trade after the other, and it refuses a trade
  # whose turn comes after the disconnect.
  class StopOrderTest < FakeServiceTest
    def run_until_protect(slow)
      @state.trade_state = :COMPLETED
      @state.positions = []
      @state.position_after_trade = %w[p9 7 600]
      gate = Mutex.new
      @order = Queue.new
      @protecting = Queue.new
      order = @order
      protecting = @protecting
      @state.define_singleton_method(:trade) do |operation, request, call|
        order << "#{operation} sent"
        gate.synchronize do
          if operation == "PositionModify"
            protecting << true
            sleep(slow)
          end
          raise GRPC::NotFound, "Connection was disconnected before dispatch." if count("Disconnect").positive?

          super(operation, request, call).tap { order << "#{operation} done" }
        end
      end
      @state.define_singleton_method(:saw) do |method, request, call|
        order << method if method == "Disconnect"
        super(method, request, call)
      end
      @old = $stdout
      $stdout = @out = StringIO.new
      ENV["MRPC_GRPC_SERVER"] = @server.address
      ENV["TRADELOCKER_ACCOUNT_NUMBER"] = "1001"
      ENV["CTRADER_ACCESS_TOKEN"] = ENV["TRADELOCKER_EMAIL"] = ENV["TRADELOCKER_PASSWORD"] = ENV["TRADELOCKER_SERVER"] = "x"
      @program = background do
        SignIn.main { |account| Trading.run(account) }
      rescue SystemExit => e
        e.status
      end
      assert @protecting.pop(timeout: 30), "it never protected the position"
      @started = Time.now
    end

    def teardown
      $stdout = @old if @old
      %w[MRPC_GRPC_SERVER TRADELOCKER_ACCOUNT_NUMBER CTRADER_ACCESS_TOKEN TRADELOCKER_EMAIL TRADELOCKER_PASSWORD TRADELOCKER_SERVER].each { |name| ENV.delete(name) }
      super
    end

    def stop(name) = @program.raise(SignalException.new(name))

    # The status the program ended with, and what reached the service in which order.
    def ended
      status = @program.value
      @took = Time.now - @started
      seen = Array.new(@order.size) { @order.pop }
      [status, seen]
    end

    HURRY = %w[TERM HUP] & Signal.list.keys

    HURRY.each do |signal|
      define_method("test_#{signal}_the_disconnect_waits_for_a_close_behind_a_slow_trade") do
        run_until_protect(1)
        stop(signal)
        status, seen = ended
        assert_equal 128 + Signal.list[signal], status
        assert_operator seen.index("PositionClose done"), :<, seen.index("Disconnect"), seen.inspect
        assert_empty @state.positions
        assert_equal 1, seen.count("PositionClose sent")
      end

      define_method("test_#{signal}_the_disconnect_goes_out_two_seconds_after_the_close_at_the_latest") do
        run_until_protect(7)
        stop(signal)
        status, seen = ended
        assert_equal 128 + Signal.list[signal], status
        assert_operator seen.index("PositionClose sent"), :<, seen.index("Disconnect"), seen.inspect
        assert_operator @took, :>=, 2
        assert_operator @took, :<, 6.5
        lines = @out.string.lines
        assert_operator lines.index { |l| l.start_with?("WARNING: stopping. Position p9 and the connection") }, :<, lines.index { |l| l.include?("may still be open") }
        assert_includes @out.string, "WARNING: position p9 may still be open"
      end
    end

    def test_after_ctrl_c_the_close_gets_the_time_it_needs
      run_until_protect(4)
      stop("INT")
      status, seen = ended
      assert_equal 130, status
      assert_operator seen.index("PositionClose done"), :<, seen.index("Disconnect"), seen.inspect
      assert_empty @state.positions
    end

    def test_a_stop_while_the_close_waits_does_not_cancel_it
      run_until_protect(0)
      release = Queue.new
      order = @order
      @state.define_singleton_method(:trade) do |operation, request, call|
        order << "#{operation} sent"
        release.pop if operation == "PositionClose"
        super(operation, request, call)
      end
      wait_until { @state.count("Disconnect").positive? || !@program.alive? || order_has("PositionClose sent") }
      stop("INT")
      sleep(0.3)
      release << true
      status, seen = ended
      assert_equal 130, status
      assert_equal 1, seen.count("PositionClose sent")
      assert_empty @state.positions
    end

    def order_has(entry)
      seen = Array.new(@order.size) { @order.pop }
      seen.each { |x| @order << x }
      seen.include?(entry)
    end
  end

  # A stop after an unclear answer is "unknown", never just "stopped". No timers: every stop comes at an exact point.
  class StopRuleTest < FakeServiceTest
    FINAL_STATES = %i[COMPLETED REJECTED EXPIRED_BEFORE_DISPATCH].freeze
    UNCLEAR_STATES = %i[ACCEPTED DISPATCHING SUBMITTED EXECUTION_UNKNOWN].freeze

    def setup
      super
      @state.positions = [%w[p1 7 1], %w[p2 7 2], %w[p3 7 3]]
      @answers = {}
    end

    # Every way a program can be stopped: Ctrl+C, exit, an error from another thread, and both kinds of Timeout.
    def self.stops
      list = { interrupt: -> { raise Interrupt }, exit: -> { raise SystemExit }, error: -> { raise IOError }, throw: -> { throw :out } }
      list[:timeout] = -> { raise Timeout::ExitException.new("stop") } if defined?(Timeout::ExitException)
      list
    end

    # What the service answers for each position: a state, or [status, text].
    def answer(answers)
      @state.define_singleton_method(:trade) do |operation, request, call|
        kind = answers[request.respond_to?(:position_id) ? request.position_id : operation]
        if kind.is_a?(Array)
          arrived(operation, request, call)
          raise GRPC::BadStatus.new_status_exception(*kind)
        end
        super(operation, request, call).tap { |command| command.state = kind if kind }
      end
    end

    # Runs the block and gives what came out of it: the error, or :thrown.
    def outcome
      catch(:out) { return yield }
      :thrown
    rescue Exception => e # rubocop:disable Lint/RescueException
      e
    end

    # The TradeOutcomeUnknown of a stop, in the error itself or attached to a stop that goes on.
    def unknown(error)
      lost = error.is_a?(SDK::StoppedTrade) ? error.trade_outcome : error
      assert_instance_of SDK::TradeOutcomeUnknown, lost
      lost
    end

    # Stops just before the close of the given position is prepared.
    def stop_before(position_id, leave, sugar: SDK::TradeLockerSugar.new(@service))
      sugar.define_singleton_method(:close_one) do |result, *rest|
        leave.call if result.position_id == position_id
        super(result, *rest)
      end
      sugar.singleton_class.send(:private, :close_one)
      sugar
    end

    stops.each do |kind, leave|
      define_method("test_#{kind}_before_the_first_close_is_a_plain_stop") do
        error = outcome { stop_before("p1", leave).close_all }
        refute_kind_of SDK::StoppedTrade, error
        refute_kind_of SDK::TradeOutcomeUnknown, error
        assert_equal 0, @state.count("PositionClose")
      end

      (UNCLEAR_STATES + [[14, ""], [4, ""]]).each do |first|
        define_method("test_#{kind}_between_two_closes_after_#{Array(first).join('_')}_is_unknown") do
          answer("p1" => first)
          # After a lost answer close_all sends nothing more, so the stop is put after the first close itself.
          sugar = SDK::TradeLockerSugar.new(@service)
          sugar.define_singleton_method(:close_one) { |result, *rest| super(result, *rest).tap { leave.call if result.position_id == "p1" } }
          sugar.singleton_class.send(:private, :close_one)
          lost = unknown(outcome { sugar.close_all })
          assert_equal [@state.requests["PositionClose"].client_request_id, "PositionClose", 3], [lost.client_request_id, lost.operation, lost.results.size]
          assert_equal [true, false, false], lost.results.map(&:attempted)
          assert_equal 1, @state.count("PositionClose")
        end
      end

      (UNCLEAR_STATES - [:EXECUTION_UNKNOWN]).each do |first| # nothing is sent after that one
        define_method("test_#{kind}_names_the_unclear_close_and_not_a_later_final_one_#{first}") do
          answer("p1" => first, "p2" => :COMPLETED)
          lost = unknown(outcome { stop_before("p3", leave).close_all })
          first_id = lost.results[0].client_request_id
          assert_equal [first_id, %i[p1 p2], [first, :COMPLETED]], [lost.client_request_id, lost.results.select(&:attempted).map { |r| r.position_id.to_sym }, lost.results.first(2).map { |r| r.command.state }]
          assert_equal 2, @state.count("PositionClose")
        end
      end

      define_method("test_#{kind}_after_the_last_close_is_unknown_when_one_is_unclear") do
        answer("p1" => :SUBMITTED, "p2" => :COMPLETED, "p3" => :REJECTED)
        sugar = SDK::TradeLockerSugar.new(@service)
        sugar.define_singleton_method(:close_one) { |result, *rest| super(result, *rest).tap { leave.call if result.position_id == "p3" } }
        sugar.singleton_class.send(:private, :close_one)
        lost = unknown(outcome { sugar.close_all })
        assert_equal lost.results[0].client_request_id, lost.client_request_id
        assert_equal %i[SUBMITTED COMPLETED REJECTED], lost.results.map { |r| r.command.state }
      end

      define_method("test_#{kind}_before_a_close_leaves_is_unknown") do
        account = @account
        account.define_singleton_method(:execute) { |*| leave.call }
        account.singleton_class.send(:private, :execute)
        service = @service
        positions = @state.positions.map { |id, symbol, quantity| PB::Position.new(id: id, symbol_id: symbol, quantity: SDK.dec(quantity.to_i)) }
        service.define_singleton_method(:positions) { |*, **| positions }
        lost = unknown(outcome { SDK::TradeLockerSugar.new(service).close_all })
        assert_equal [true, false, false], lost.results.map(&:attempted)
        assert_equal lost.results[0].client_request_id, lost.client_request_id
      end

      # The answer was received, and the stop comes before it is handed on.
      define_method("test_#{kind}_while_the_answer_is_on_its_way_is_unknown") do
        @account.define_singleton_method(:came_from) { |command, id| command.operation == "PositionClose" ? leave.call : super(command, id) }
        @account.singleton_class.send(:private, :came_from)
        lost = unknown(outcome { @sugar.close_all })
        assert_equal @state.requests["PositionClose"].client_request_id, lost.client_request_id
        assert_equal 1, @state.count("PositionClose")
      end

      # The same points for the market order helper.
      define_method("test_#{kind}_before_the_market_order_is_a_plain_stop") do
        @service.define_singleton_method(:order) { |*, **| leave.call }
        error = outcome { @sugar.buy_market_and_wait("EURUSD", 1) }
        refute_kind_of SDK::StoppedTrade, error
        refute_kind_of SDK::TradeOutcomeUnknown, error
      end

      (UNCLEAR_STATES + FINAL_STATES).each do |state|
        define_method("test_#{kind}_after_a_market_order_answered_#{state}_keeps_its_request_id") do
          answer("OrderSend" => state)
          @service.define_singleton_method(:wait_for_result) { |*, **| leave.call }
          lost = unknown(outcome { @sugar.buy_market_and_wait("EURUSD", 1) })
          assert_equal [@state.requests["OrderSend"].client_request_id, "OrderSend", state], [lost.client_request_id, lost.operation, lost.results[0].command.state]
        end
      end

      define_method("test_#{kind}_while_the_position_is_looked_for_keeps_the_request_id") do
        answer("OrderSend" => :COMPLETED)
        @sugar.define_singleton_method(:find_position) { |*| leave.call }
        @sugar.singleton_class.send(:private, :find_position)
        lost = unknown(outcome { @sugar.buy_market_and_wait("EURUSD", 1) })
        assert_equal [@state.requests["OrderSend"].client_request_id, :COMPLETED], [lost.client_request_id, lost.results[0].command.state]
      end
    end

    # At the server: the service has the close and has not answered.
    { interrupt: Interrupt, error: IOError }.each do |kind, error_class|
      define_method("test_#{kind}_during_a_close_at_the_server_is_unknown") do
        answer("p1" => :SUBMITTED)
        arrived = Queue.new
        release = Queue.new
        @state.define_singleton_method(:trade) do |operation, request, call|
          if request.position_id == "p2"
            arrived << request.client_request_id
            release.pop
          end
          super(operation, request, call)
        end
        thread = background { outcome { @sugar.close_all } }
        id = arrived.pop(timeout: 60)
        thread.raise(error_class)
        lost = unknown(thread.value)
        release << true
        assert_equal id, lost.client_request_id
        assert_equal [true, true, false], lost.results.map(&:attempted)
      end
    end

    # In the caller's own block: an outside stop keeps the unclear close, the block's own errors and break stay as they are.
    def test_an_outside_stop_inside_the_callers_block_is_unknown_too
      answer("p1" => :SUBMITTED)
      %i[interrupt exit timeout].each do |kind|
        leave = self.class.stops[kind] or next
        lost = unknown(outcome { @sugar.close_all { leave.call } })
        assert_equal @state.requests["PositionClose"].client_request_id, lost.client_request_id
        assert_equal [true, false, false], lost.results.map(&:attempted)
      end
      assert_instance_of ZeroDivisionError, outcome { @sugar.close_all { 1 / 0 } }
      assert_equal :left, @sugar.close_all { break :left }
      answer("p1" => :COMPLETED)
      refute_kind_of SDK::StoppedTrade, outcome { @sugar.close_all { raise Interrupt } }
    end

    def test_a_closed_account_before_anything_was_sent_is_the_plain_error
      @account.close
      assert_instance_of SDK::ClosedError, outcome { @sugar.close_all }
      assert_instance_of SDK::ClosedError, outcome { @sugar.buy_market_and_wait("EURUSD", 1) }
    end

    def test_an_account_closed_before_the_first_close_is_the_plain_error
      account = @account
      error = outcome { stop_before("p1", -> { account.close }).close_all }
      assert_instance_of SDK::ClosedError, error
      assert_equal 0, @state.count("PositionClose")
    end

    (UNCLEAR_STATES - [:EXECUTION_UNKNOWN]).each do |state|
      define_method("test_an_account_closed_between_closes_after_#{state}_is_unknown") do
        answer("p1" => state)
        account = @account
        lost = unknown(outcome { stop_before("p2", -> { account.close }).close_all })
        assert_equal [lost.results[0].client_request_id, SDK::ClosedError], [lost.client_request_id, lost.cause.class]
        assert_equal [true, false, false], lost.results.map(&:attempted)
      end
    end

    def test_final_is_told_per_answer
      FINAL_STATES.each { |state| assert_predicate SDK::CloseResult.new("p", "r", true, PB::Command.new(state: state), nil), :final? }
      UNCLEAR_STATES.each { |state| refute_predicate SDK::CloseResult.new("p", "r", true, PB::Command.new(state: state), nil), :final? }
      refusal = SDK::ApiException.new("API_KEY_READ_ONLY", "x", 7)
      lost = SDK::TradeOutcomeUnknown.new("PositionClose", "r", 14)
      assert_equal [true, false, false, false], [[true, refusal], [true, lost], [true, nil], [false, refusal]].map { |sent, error| SDK::CloseResult.new("p", "r", sent, nil, error).final? }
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
