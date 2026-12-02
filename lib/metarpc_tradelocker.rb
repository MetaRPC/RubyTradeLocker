# frozen_string_literal: true

# The generated files live in <gem root>/package and require each other by bare name.
package = File.expand_path("../package", __dir__)
$LOAD_PATH.unshift(package) unless $LOAD_PATH.include?(package)
require "tradelocker_services_pb"

# Ruby SDK for the MetaRPC TradeLocker API (tl.mrpc.pro), in three layers:
#
#   TradeLockerAccount: one method per call, raw messages
#   TradeLockerService: BigDecimal values and symbol names
#   TradeLockerSugar:   one-line trading
module MetaRPC
  module TradeLocker
    # The generated messages.
    PB = ::TradelockerApi::V1
  end
end

require_relative "metarpc_tradelocker/version"
require_relative "metarpc_tradelocker/errors"
require_relative "metarpc_tradelocker/discreet_messages"
require_relative "metarpc_tradelocker/values"
require_relative "metarpc_tradelocker/event_stream"
require_relative "metarpc_tradelocker/tradelocker_account"
require_relative "metarpc_tradelocker/tradelocker_service"
require_relative "metarpc_tradelocker/tradelocker_sugar"
