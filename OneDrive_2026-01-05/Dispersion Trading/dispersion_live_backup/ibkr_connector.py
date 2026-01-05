"""
IBKR Connector for Dispersion Trading
=====================================

This module handles connection to Interactive Brokers TWS/Gateway
and fetches real-time implied volatility data for QQQ and components.

UPDATED: Now uses QQQ instead of NDX for better liquidity and lower costs.

Requirements:
- IBKR TWS or IB Gateway running
- Paper trading or live account
- Market data subscriptions for options

Usage:
    from ibkr_connector import IBKRConnector
    
    connector = IBKRConnector()
    connector.connect()
    iv_data = connector.get_component_ivs()
    connector.disconnect()
"""

from ibapi.client import EClient
from ibapi.wrapper import EWrapper
from ibapi.contract import Contract
from ibapi.ticktype import TickTypeEnum
import threading
import time
import pandas as pd
import numpy as np
from datetime import datetime
import queue

# =============================================================================
# CONFIGURATION
# =============================================================================

# IBKR Connection Settings
TWS_HOST = "127.0.0.1"
TWS_PORT = 7497  # 7497 for paper trading, 7496 for live
CLIENT_ID = 1

# Data Mode: Set to True to use delayed data (free), False for real-time (requires subscription)
USE_DELAYED_DATA = True

# INDEX CONFIGURATION
# Changed from NDX to QQQ for better liquidity and lower transaction costs
# QQQ tracks NDX with 99.86% correlation, 98.94% IV correlation
INDEX_SYMBOL = "QQQ"  # ETF tracking NDX
INDEX_TYPE = "STK"    # QQQ is a stock/ETF, not an index
VXN_SYMBOL = "VXN"    # NASDAQ Volatility Index (backup for IV)

# NDX Components (top holdings by weight) - same components, QQQ tracks these
NDX_COMPONENTS = [
    ("NVDA", 0.1213), ("AAPL", 0.1147), ("GOOGL", 0.1055), ("GOOG", 0.1055),
    ("MSFT", 0.0999), ("AMZN", 0.0674), ("META", 0.0462), ("AVGO", 0.0454),
    ("TSLA", 0.0448), ("NFLX", 0.0121), ("ASML", 0.0120), ("COST", 0.0108),
    ("AMD", 0.0096), ("CSCO", 0.0088), ("MU", 0.0076), ("TMUS", 0.0062),
    ("AMAT", 0.0059), ("PEP", 0.0059), ("LRCX", 0.0058), ("ISRG", 0.0056),
    ("QCOM", 0.0054), ("INTU", 0.0052), ("INTC", 0.0051), ("BKNG", 0.0050),
    ("AMGN", 0.0050), ("TXN", 0.0046), ("KLAC", 0.0046), ("PDD", 0.0044),
    ("GILD", 0.0042), ("ADBE", 0.0042), ("ADI", 0.0039), ("ARM", 0.0037),
    ("PANW", 0.0037), ("HON", 0.0036), ("CRWD", 0.0035), ("VRTX", 0.0033),
    ("CEG", 0.0032), ("ADP", 0.0030), ("CMCSA", 0.0029), ("MELI", 0.0028),
    ("DASH", 0.0028), ("SBUX", 0.0028), ("CDNS", 0.0025), ("SNPS", 0.0024),
    ("MAR", 0.0023), ("ABNB", 0.0023), ("ORLY", 0.0023), ("REGN", 0.0022),
    ("CTAS", 0.0021), ("WBD", 0.0021),
]

# =============================================================================
# IBKR WRAPPER CLASS
# =============================================================================

class IBKRWrapper(EWrapper):
    """Handles callbacks from IBKR API."""
    
    def __init__(self):
        EWrapper.__init__(self)
        self.iv_data = {}
        self.price_data = {}
        self.data_received = threading.Event()
        self.error_queue = queue.Queue()
        self.next_order_id = None
        
    def error(self, reqId, errorCode, errorString, advancedOrderRejectJson=""):
        """Handle errors from IBKR."""
        error_msg = f"Error {errorCode}: {errorString}"
        if reqId != -1:
            error_msg = f"ReqId {reqId} - {error_msg}"
        print(f"  IBKR Error: {error_msg}")
        self.error_queue.put((reqId, errorCode, errorString))
    
    def nextValidId(self, orderId):
        """Receive next valid order ID."""
        self.next_order_id = orderId
        print(f"  Next valid order ID: {orderId}")
    
    def tickPrice(self, reqId, tickType, price, attrib):
        """Handle price tick data."""
        # Handle both real-time and delayed tick types
        # LAST=4, CLOSE=9, DELAYED_LAST=68, DELAYED_CLOSE=75
        if tickType in [4, 9, 68, 75] and price > 0:
            self.price_data[reqId] = price
            self.data_received.set()
    
    def tickOptionComputation(self, reqId, tickType, tickAttrib, impliedVol, 
                               delta, optPrice, pvDividend, gamma, vega, theta, undPrice):
        """Handle option computation data including implied volatility."""
        # tickType 13 = MODEL_OPTION (model IV)
        # tickType 10 = BID_OPTION_COMPUTATION
        # tickType 11 = ASK_OPTION_COMPUTATION
        # tickType 12 = LAST_OPTION_COMPUTATION
        
        if impliedVol is not None and impliedVol > 0:
            # Convert to percentage
            iv_pct = impliedVol * 100
            self.iv_data[reqId] = {
                'iv': iv_pct,
                'delta': delta,
                'gamma': gamma,
                'vega': vega,
                'theta': theta,
                'undPrice': undPrice
            }
            self.data_received.set()
    
    def tickGeneric(self, reqId, tickType, value):
        """Handle generic tick data."""
        # tickType 24 = OPTION_IMPLIED_VOL
        if tickType == 24 and value > 0:
            self.iv_data[reqId] = {'iv': value * 100}
            self.data_received.set()


# =============================================================================
# IBKR CLIENT CLASS
# =============================================================================

class IBKRClient(EClient):
    """IBKR API client."""
    
    def __init__(self, wrapper):
        EClient.__init__(self, wrapper)


# =============================================================================
# MAIN CONNECTOR CLASS
# =============================================================================

class IBKRConnector:
    """
    Main connector class for IBKR dispersion trading.
    
    Handles:
    - Connection to TWS/Gateway
    - Fetching real-time IV for QQQ (index proxy) and components
    - Creating option contracts
    
    NOTE: Updated to use QQQ instead of NDX for:
    - 40x better liquidity
    - 97% tighter bid-ask spreads
    - Smaller contract sizes for better position sizing
    """
    
    def __init__(self, host=TWS_HOST, port=TWS_PORT, client_id=CLIENT_ID):
        self.host = host
        self.port = port
        self.client_id = client_id
        self.wrapper = IBKRWrapper()
        self.client = IBKRClient(self.wrapper)
        self.connected = False
        self.req_id_counter = 1
        
    def connect(self):
        """Connect to IBKR TWS/Gateway."""
        print(f"Connecting to IBKR at {self.host}:{self.port}...")
        
        self.client.connect(self.host, self.port, self.client_id)
        
        # Start message processing thread
        self.api_thread = threading.Thread(target=self.client.run, daemon=True)
        self.api_thread.start()
        
        # Wait for connection
        time.sleep(2)
        
        if self.client.isConnected():
            self.connected = True
            
            # Switch to delayed data if configured (MUST be done after connection)
            if USE_DELAYED_DATA:
                print("  Switching to delayed market data (free)...")
                self.client.reqMarketDataType(3)  # 3 = delayed data
                time.sleep(0.5)
            
            print("✓ Connected to IBKR")
            return True
        else:
            print("✗ Failed to connect to IBKR")
            return False
    
    def disconnect(self):
        """Disconnect from IBKR."""
        if self.connected:
            self.client.disconnect()
            self.connected = False
            print("✓ Disconnected from IBKR")
    
    def _get_next_req_id(self):
        """Get next request ID."""
        req_id = self.req_id_counter
        self.req_id_counter += 1
        return req_id
    
    def create_stock_contract(self, symbol):
        """Create a stock contract."""
        contract = Contract()
        contract.symbol = symbol
        contract.secType = "STK"
        contract.exchange = "SMART"
        contract.currency = "USD"
        return contract
    
    def create_index_contract(self, symbol="NDX"):
        """Create an index contract."""
        contract = Contract()
        contract.symbol = symbol
        contract.secType = "IND"
        contract.exchange = "NASDAQ"
        contract.currency = "USD"
        return contract
    
    def create_option_contract(self, symbol, expiry, strike, right, sec_type="OPT"):
        """
        Create an option contract.
        
        Args:
            symbol: Underlying symbol
            expiry: Expiration date (YYYYMMDD format)
            strike: Strike price
            right: "C" for call, "P" for put
            sec_type: "OPT" for stock options, "IND" for index options
        """
        contract = Contract()
        contract.symbol = symbol
        contract.secType = sec_type
        contract.exchange = "SMART"
        contract.currency = "USD"
        contract.lastTradeDateOrContractMonth = expiry
        contract.strike = strike
        contract.right = right
        contract.multiplier = "100"
        return contract
    
    def get_stock_iv(self, symbol, timeout=10):
        """
        Get implied volatility for a stock using option chain.
        
        This requests the 30-day ATM implied volatility.
        """
        req_id = self._get_next_req_id()
        contract = self.create_stock_contract(symbol)
        
        # Switch to delayed data if configured
        if USE_DELAYED_DATA:
            self.client.reqMarketDataType(3)  # 3 = delayed data
        
        # Request generic tick for implied volatility (tick type 106)
        self.wrapper.data_received.clear()
        self.client.reqMktData(req_id, contract, "106", False, False, [])
        
        # Wait for data
        self.wrapper.data_received.wait(timeout)
        
        # Cancel market data
        self.client.cancelMktData(req_id)
        
        # Return IV if available
        if req_id in self.wrapper.iv_data:
            return self.wrapper.iv_data[req_id].get('iv')
        return None
    
    def get_qqq_iv(self, timeout=10):
        """
        Get implied volatility for QQQ.
        
        QQQ is an ETF, so we use the stock IV method.
        Falls back to VXN if QQQ IV is not available.
        """
        print(f"  Fetching {INDEX_SYMBOL} IV...")
        
        iv = self.get_stock_iv(INDEX_SYMBOL, timeout)
        
        if iv is not None:
            print(f"  {INDEX_SYMBOL} IV = {iv:.2f}%")
            return iv
        
        # Fallback to VXN if QQQ IV not available
        print(f"  {INDEX_SYMBOL} IV not available, trying VXN as proxy...")
        return self.get_vxn_level(timeout)
    
    def get_index_iv(self, symbol="QQQ", timeout=10):
        """
        Get implied volatility for the index proxy (QQQ).
        
        This is a wrapper for backward compatibility.
        Now uses QQQ instead of NDX.
        """
        if symbol in ["QQQ", "NDX"]:
            return self.get_qqq_iv(timeout)
        
        # For other indices, use the old method
        if USE_DELAYED_DATA:
            self.client.reqMarketDataType(3)
        
        req_id = self._get_next_req_id()
        contract = self.create_index_contract(symbol)
        
        self.wrapper.data_received.clear()
        self.client.reqMktData(req_id, contract, "106", False, False, [])
        
        self.wrapper.data_received.wait(timeout)
        self.client.cancelMktData(req_id)
        
        if req_id in self.wrapper.iv_data:
            return self.wrapper.iv_data[req_id].get('iv')
        
        return None
    
    def get_vxn_level(self, timeout=10):
        """
        Get VXN (NASDAQ Volatility Index) level as a proxy for index IV.
        
        VXN represents 30-day implied volatility of NDX.
        """
        req_id = self._get_next_req_id()
        
        # Create VXN contract
        contract = Contract()
        contract.symbol = "VXN"
        contract.secType = "IND"
        contract.exchange = "CBOE"
        contract.currency = "USD"
        
        # Switch to delayed data if configured
        if USE_DELAYED_DATA:
            self.client.reqMarketDataType(3)
        
        self.wrapper.data_received.clear()
        self.wrapper.price_data = {}
        
        # Request last price for VXN
        self.client.reqMktData(req_id, contract, "", False, False, [])
        
        # Wait for data
        time.sleep(timeout)
        self.client.cancelMktData(req_id)
        
        # VXN level IS the implied volatility (already in percentage)
        if req_id in self.wrapper.price_data:
            vxn_level = self.wrapper.price_data[req_id]
            print(f"  VXN level: {vxn_level:.2f}%")
            return vxn_level
        
        return None
    
    def get_vix_level(self, timeout=10):
        """
        Get VIX level as a backup proxy for index implied volatility.
        
        VIX represents 30-day implied volatility of SPX.
        """
        req_id = self._get_next_req_id()
        
        # Create VIX contract
        contract = Contract()
        contract.symbol = "VIX"
        contract.secType = "IND"
        contract.exchange = "CBOE"
        contract.currency = "USD"
        
        if USE_DELAYED_DATA:
            self.client.reqMarketDataType(3)
        
        self.wrapper.data_received.clear()
        self.wrapper.price_data = {}
        
        self.client.reqMktData(req_id, contract, "", False, False, [])
        
        time.sleep(timeout)
        self.client.cancelMktData(req_id)
        
        if req_id in self.wrapper.price_data:
            vix_level = self.wrapper.price_data[req_id]
            print(f"  VIX level: {vix_level:.2f}%")
            return vix_level
        
        return None
    
    def get_all_component_ivs(self, components=None, timeout_per_stock=5):
        """
        Get implied volatility for all components.
        
        Args:
            components: List of (symbol, weight) tuples. Uses default if None.
            timeout_per_stock: Timeout in seconds per stock
            
        Returns:
            Dict of {symbol: iv_value}
        """
        if components is None:
            components = NDX_COMPONENTS
        
        print(f"\nFetching IV for {len(components)} components...")
        
        iv_results = {}
        
        for i, (symbol, weight) in enumerate(components):
            print(f"  [{i+1}/{len(components)}] {symbol}...", end=" ")
            
            iv = self.get_stock_iv(symbol, timeout=timeout_per_stock)
            
            if iv is not None:
                iv_results[symbol] = iv
                print(f"IV = {iv:.2f}%")
            else:
                print("No data")
            
            time.sleep(0.5)  # Rate limiting
        
        print(f"\n✓ Got IV for {len(iv_results)}/{len(components)} components")
        return iv_results
    
    def get_dispersion_data(self):
        """
        Get all data needed for dispersion signal calculation.
        
        Returns:
            Dict with 'index_iv', 'component_ivs', 'weights', 'timestamp'
        
        NOTE: Now uses QQQ IV instead of NDX IV.
        """
        print("\n" + "=" * 50)
        print("FETCHING DISPERSION DATA")
        print("=" * 50)
        
        # Get QQQ IV (index proxy)
        print(f"\n1. Fetching {INDEX_SYMBOL} IV...")
        index_iv = self.get_qqq_iv()
        if index_iv:
            print(f"   {INDEX_SYMBOL} IV = {index_iv:.2f}%")
        else:
            print(f"   Warning: Could not get {INDEX_SYMBOL} IV")
        
        # Get component IVs
        print("\n2. Fetching component IVs...")
        component_ivs = self.get_all_component_ivs()
        
        # Create weights dict
        weights = {symbol: weight for symbol, weight in NDX_COMPONENTS}
        
        return {
            'index_iv': index_iv,
            'ndx_iv': index_iv,  # Backward compatibility
            'qqq_iv': index_iv,  # New field
            'component_ivs': component_ivs,
            'weights': weights,
            'timestamp': datetime.now(),
            'index_symbol': INDEX_SYMBOL
        }


# =============================================================================
# STANDALONE TEST
# =============================================================================

def test_connection():
    """Test IBKR connection and data fetching."""
    print("=" * 60)
    print("IBKR CONNECTOR TEST (QQQ MODE)")
    print("=" * 60)
    print("\nMake sure TWS or IB Gateway is running!")
    print(f"Connecting to {TWS_HOST}:{TWS_PORT}...")
    print(f"Index Symbol: {INDEX_SYMBOL}")
    
    connector = IBKRConnector()
    
    if connector.connect():
        print("\n--- Testing Data Fetch ---")
        
        # Test QQQ IV
        print(f"\nTesting {INDEX_SYMBOL} IV fetch...")
        qqq_iv = connector.get_qqq_iv()
        if qqq_iv:
            print(f"  {INDEX_SYMBOL} IV = {qqq_iv:.2f}%")
        else:
            print(f"  Could not get {INDEX_SYMBOL} IV")
        
        # Test single stock IV
        print("\nTesting AAPL IV fetch...")
        aapl_iv = connector.get_stock_iv("AAPL")
        if aapl_iv:
            print(f"  AAPL IV = {aapl_iv:.2f}%")
        else:
            print("  Could not get AAPL IV")
        
        # Test VXN
        print("\nTesting VXN fetch...")
        vxn = connector.get_vxn_level()
        if vxn:
            print(f"  VXN = {vxn:.2f}%")
        else:
            print("  Could not get VXN")
        
        connector.disconnect()
    else:
        print("\nConnection failed. Check that:")
        print("1. TWS or IB Gateway is running")
        print("2. API connections are enabled in settings")
        print("3. Port number is correct (7497 for paper, 7496 for live)")


if __name__ == "__main__":
    test_connection()
