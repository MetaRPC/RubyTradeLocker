# frozen_string_literal: true

require "grpc"
require "json"

module MetaRPC
  module TradeLocker
    # Printing, logging, JSON and YAML of an object that holds secrets show only its short text.
    module Discreet
      def to_s = inspect
      def as_json(*) = inspect
      def to_json(*arguments) = inspect.to_json(*arguments)
      def encode_with(coder) = coder["object"] = inspect
      def pretty_print(printer) = printer.text(inspect)
    end
    private_constant :Discreet

    # The service refused the call.
    #
    # +code+ is a stable reason such as TERMINAL_INSTANCE_NOT_FOUND, or the name of the gRPC status when there is no reason.
    class ApiException < StandardError
      CODES = GRPC::Core::StatusCodes
      STATUS_NAMES = CODES.constants.to_h { |name| [CODES.const_get(name), name.to_s] }.freeze
      REASON = /\A([A-Z0-9_]{3,})(?::|\z)/

      # Texts of the gRPC library itself. A status with such a text was never sent by the service.
      MADE_UP = /\A(Stream removed|Received http2 header|No status received|CLIENT:|failed to connect|Failed to connect)|RST_STREAM|GOAWAY|larger than max/
      # A status the service may use to refuse a call.
      REFUSALS = [CODES::INVALID_ARGUMENT, CODES::NOT_FOUND, CODES::ALREADY_EXISTS, CODES::PERMISSION_DENIED, CODES::UNAUTHENTICATED,
                  CODES::FAILED_PRECONDITION, CODES::ABORTED, CODES::OUT_OF_RANGE, CODES::UNIMPLEMENTED, CODES::RESOURCE_EXHAUSTED].freeze
      private_constant :MADE_UP, :REFUSALS

      # code: the reason. status_code: the gRPC status number, see GRPC::Core::StatusCodes.
      attr_reader :code, :status_code

      # The request id of the trading call that failed, else nil.
      attr_accessor :client_request_id

      # The connection id the failed call used, when known. Keep it private.
      attr_accessor :connection_id

      # The HTTP status of a failed browser sign-in request, else nil.
      attr_accessor :http_status

      def initialize(code, message, status_code, reason: false)
        text = message.to_s
        super(text.empty? ? code : text)
        @code = code
        @status_code = status_code
        @reason = reason
      end

      # For YAML: everything but the full connection id and the results of a helper.
      def encode_with(coder)
        coder["code"] = code
        coder["message"] = message
        coder["status"] = status_name
        coder["client_request_id"] = client_request_id
        coder["connection_id"] = "#{connection_id[0, 4]}..." unless connection_id.to_s.empty?
      end

      # The gRPC status as text, for example "NOT_FOUND".
      def status_name = STATUS_NAMES.fetch(status_code, status_code.to_s)

      # True when the service sent a reason, not only a status.
      def reason? = @reason

      # Turns a gRPC error into an ApiException.
      def self.from_status(error)
        detail = error.details.to_s.strip
        token = detail[REASON, 1]
        status = STATUS_NAMES.fetch(error.code, error.code.to_s)
        new(token || status, detail, error.code, reason: !token.nil? && token != status)
      end

      # True when the service itself refused the call. False when nobody can tell: the gRPC library or a proxy made the status up.
      def self.refusal?(error)
        return false unless error.is_a?(GRPC::BadStatus) && REFUSALS.include?(error.code)

        detail = error.details.to_s.strip
        return true if detail.match?(REASON)

        !detail.empty? && error.code != CODES::RESOURCE_EXHAUSTED && !detail.match?(MADE_UP)
      end
    end

    # A trading call lost its answer. The trade may or may not have happened. It was NOT sent again.
    #
    # TradeLockerService#resolve_outcome asks what became of it. Check the open positions before doing anything else.
    class TradeOutcomeUnknown < ApiException
      OUTCOME_UNKNOWN = "TRADE_OUTCOME_UNKNOWN"

      attr_reader :operation

      # What a helper knew when it was stopped: the CloseResults of close_all, or the MarketResult of buy_market_and_wait. Else nil.
      attr_accessor :results

      def initialize(operation, client_request_id, status_code, connection_id = "", by_caller: false)
        super(OUTCOME_UNKNOWN,
              "#{OUTCOME_UNKNOWN}: #{operation} #{client_request_id} lost its answer (#{STATUS_NAMES.fetch(status_code, status_code)}); " \
              "it may or may not have been executed and was not sent again.", status_code)
        @operation = operation
        @by_caller = by_caller
        self.client_request_id = client_request_id
        self.connection_id = connection_id
      end

      # True when the program itself ended the call, for example with Timeout.timeout.
      def by_caller? = @by_caller
    end

    # The account object was closed, or it is used in another process than the one that made it. Nothing was sent.
    class ClosedError < RuntimeError
    end

    # Mixed into an Interrupt, SystemExit, signal or other stop of the program that arrived after a trade was sent.
    # The stop goes on as it is; trade_outcome says which trade was on its way (its results holds what a helper knew).
    module StoppedTrade
      attr_accessor :trade_outcome
    end

    # Watches code that has sent a trade: whatever ends it from outside, the request id is not lost and the stop is not swallowed.
    #
    # Timeout.timeout of Ruby 3.2 leaves with a throw, which no rescue sees, so this uses ensure as well.
    # A thread that is being killed is left alone.
    module Watched
      # outcome makes the TradeOutcomeUnknown, or gives nil when no trade was sent yet.
      # foreign tells whether the caller's own block is running: its ordinary errors and its break are not ours.
      def self.run(outcome, foreign = -> { false })
        done = false
        value = yield
        done = true
        value
      rescue ApiException
        done = true
        raise
      rescue Exception => e # rubocop:disable Lint/RescueException
        done = true
        tell(outcome.call, e) unless foreign.call && e.is_a?(StandardError)
        raise
      ensure
        tell(outcome.call, nil) unless done || foreign.call || Thread.current.status == "aborting"
      end

      # A stop of the program or the thread, not an ordinary error and not Timeout.timeout.
      def self.stop?(error)
        !error.nil? && !error.is_a?(StandardError) && error.class.name != "Timeout::ExitException"
      end

      def self.tell(lost, error)
        return if lost.nil?

        unless stop?(error)
          cause = error || ApiException.new("CANCELLED", "the caller ended the call before it was answered", GRPC::Core::StatusCodes::CANCELLED)
          raise lost, cause: cause
        end
        if error.is_a?(StoppedTrade)
          error.trade_outcome.results = lost.results if lost.results
        else
          error.extend(StoppedTrade)
          error.trade_outcome = lost
        end
      end
      private_class_method :tell
    end
    private_constant :Watched
  end
end
