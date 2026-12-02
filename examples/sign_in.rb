# frozen_string_literal: true

# Shared by the examples: signs in, lets you choose a DEMO account, connects it, runs one example, disconnects.
#
# Settings come from environment variables:
#   MRPC_API_KEY              your key from https://mrpc.pro/my (without it the key TRIAL is used)
#   MRPC_GRPC_SERVER          another server, for tests only
#   TRADELOCKER_EMAIL         your TradeLocker sign-in
#   TRADELOCKER_PASSWORD
#   TRADELOCKER_SERVER        the broker server name
#   TRADELOCKER_ACCOUNT_NUMBER    the demo account to use; without it you are asked
require_relative "../lib/metarpc_tradelocker" unless defined?(MetaRPC::TradeLocker)

module SignIn
  def self.main
    account = MetaRPC::TradeLocker::TradeLockerAccount.new(grpc_server: ENV.fetch("MRPC_GRPC_SERVER", nil))
    puts "Trial key: about 15 minutes. Do not trade unattended." if account.trial?
    sign_in(account)
    account.connect(choose(account.accounts).account_id)
    yield account
  rescue MetaRPC::TradeLocker::ApiException => e
    abort "#{e.code}: #{e.message}"
  ensure
    disconnect(account) if account
  end

  # An open connection costs money until it is disconnected, so this runs in every case.
  def self.disconnect(account)
    account.connection_ids.each do |id|
      account.disconnect(id)
    rescue MetaRPC::TradeLocker::ApiException => e
      warn "WARNING: a connection may still be open and cost money (#{e.code})." unless e.code == "TERMINAL_INSTANCE_NOT_FOUND"
    end
  ensure
    account.close
  end

  def self.sign_in(account)
    names = %w[TRADELOCKER_EMAIL TRADELOCKER_PASSWORD TRADELOCKER_SERVER]
    missing = names.select { |name| ENV.fetch(name, "").empty? }
    abort "Set these environment variables: #{missing.join(', ')}" unless missing.empty?

    account.authenticate_with_password(*names.map { |name| ENV.fetch(name) })
  end

  # Shows the accounts and returns the demo account you choose.
  def self.choose(accounts)
    abort "There is no account in this sign-in." if accounts.empty?

    accounts.each { |a| puts "#{a.account_number}  #{a.name}  #{a.currency}  #{a.live ? 'LIVE, cannot be used here' : 'demo'}" }
    wanted = ENV.fetch("TRADELOCKER_ACCOUNT_NUMBER", "")
    if wanted.empty?
      print "Account number to use: "
      wanted = $stdin.gets.to_s.strip
    end
    chosen = accounts.find { |a| a.account_number == wanted } || abort("That is not one of the accounts above.")
    abort "That is a live account. The examples use demo accounts only." if chosen.live

    chosen
  end
end
