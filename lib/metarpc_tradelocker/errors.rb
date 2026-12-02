# frozen_string_literal: true

require "grpc"

module MetaRPC
  module TradeLocker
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
        return false unless REFUSALS.include?(error.code)

        detail = error.details.to_s.strip
        return true if detail.match?(REASON)

        !detail.empty? && error.code != CODES::RESOURCE_EXHAUSTED && !detail.match?(MADE_UP)
      end
    end

    # Tells whether a method is being left against its will: by an exception or a throw from outside.
    #
    # Timeout.timeout of Ruby 3.2 leaves with a throw, which no rescue sees, so such places use ensure. A thread that is being
    # killed is left alone.
    module Interrupted
      def self.killed? = Thread.current.status == "aborting"

      # An error for a throw, which has none of its own.
      def self.error(cause = $!) # rubocop:disable Style/SpecialGlobalVars
        cause || ApiException.new("CANCELLED", "the caller ended the call before it was answered", GRPC::Core::StatusCodes::CANCELLED)
      end
    end
    private_constant :Interrupted

    # A trading call lost its answer. The trade may or may not have happened. It was NOT sent again.
    #
    # TradeLockerService#resolve_outcome asks what became of it. Check the open positions before doing anything else.
    class TradeOutcomeUnknown < ApiException
      OUTCOME_UNKNOWN = "TRADE_OUTCOME_UNKNOWN"

      attr_reader :operation

      def initialize(operation, client_request_id, status_code, connection_id = "")
        super(OUTCOME_UNKNOWN,
              "#{OUTCOME_UNKNOWN}: #{operation} #{client_request_id} lost its answer (#{STATUS_NAMES.fetch(status_code, status_code)}); " \
              "it may or may not have been executed and was not sent again.", status_code)
        @operation = operation
        self.client_request_id = client_request_id
        self.connection_id = connection_id
      end
    end
  end
end
