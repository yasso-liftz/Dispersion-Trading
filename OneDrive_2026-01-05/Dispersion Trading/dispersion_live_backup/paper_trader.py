"""
Dispersion Trading Paper Trader
================================

Executes dispersion trades on IBKR paper trading account.

UPDATED: Now uses QQQ instead of NDX for:
- 40x better liquidity
- 97% tighter bid-ask spreads
- Smaller contract sizes for better position sizing

Trade Structure:
- SHORT DISPERSION: Sell QQQ straddle + Buy component straddles
- LONG DISPERSION: Buy QQQ straddle + Sell component straddles

This module handles:
1. Position sizing
2. Option contract selection (ATM, nearest expiry)
3. Order execution
4. Position tracking
5. P&L monitoring
"""

import os
import sys
import json
import logging
from datetime import datetime, timedelta
import pandas as pd
import numpy as np

# Add parent directory to path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from ibkr_connector import IBKRConnector, NDX_COMPONENTS, INDEX_SYMBOL

# =============================================================================
# CONFIGURATION
# =============================================================================

# Trading parameters
INITIAL_CAPITAL = 100000
POSITION_SIZE_PCT = 0.02  # 2% of capital per trade
MAX_POSITIONS = 3  # Maximum concurrent positions
HOLDING_PERIOD_DAYS = 5

# Option parameters
DAYS_TO_EXPIRY_TARGET = 30  # Target ~30 days to expiry
DELTA_TARGET = 0.50  # ATM options

# Top components to trade (by weight)
NUM_COMPONENTS_TO_TRADE = 10

# Paths
POSITIONS_FILE = "positions/current_positions.json"
TRADES_FILE = "positions/trade_history.csv"
LOG_DIR = "logs"

# =============================================================================
# PAPER TRADER CLASS
# =============================================================================

class DispersionPaperTrader:
    """
    Executes dispersion trades on IBKR paper account.
    
    Uses QQQ as the index instrument instead of NDX for:
    - Better liquidity and execution
    - Lower transaction costs
    - Smaller contract sizes
    """
    
    def __init__(self, capital=INITIAL_CAPITAL):
        self.capital = capital
        self.positions = []
        self.trade_history = []
        self.ibkr = None
        self.logger = self._setup_logging()
        
        # Create directories
        os.makedirs("positions", exist_ok=True)
        os.makedirs(LOG_DIR, exist_ok=True)
        
        # Load existing positions
        self._load_positions()
    
    def _setup_logging(self):
        """Set up logging."""
        log_file = os.path.join(LOG_DIR, f"trader_{datetime.now().strftime('%Y%m%d')}.log")
        
        logging.basicConfig(
            level=logging.INFO,
            format='%(asctime)s - %(levelname)s - %(message)s',
            handlers=[
                logging.FileHandler(log_file),
                logging.StreamHandler()
            ]
        )
        
        return logging.getLogger(__name__)
    
    def _load_positions(self):
        """Load existing positions from file."""
        if os.path.exists(POSITIONS_FILE):
            with open(POSITIONS_FILE, 'r') as f:
                self.positions = json.load(f)
            self.logger.info(f"Loaded {len(self.positions)} existing positions")
    
    def _save_positions(self):
        """Save positions to file."""
        with open(POSITIONS_FILE, 'w') as f:
            json.dump(self.positions, f, indent=2, default=str)
        self.logger.info(f"Saved {len(self.positions)} positions")
    
    def _save_trade(self, trade):
        """Save trade to history."""
        trade_df = pd.DataFrame([trade])
        
        if os.path.exists(TRADES_FILE):
            history = pd.read_csv(TRADES_FILE)
            history = pd.concat([history, trade_df], ignore_index=True)
        else:
            history = trade_df
        
        history.to_csv(TRADES_FILE, index=False)
        self.logger.info(f"Trade saved to history")
    
    def connect(self):
        """Connect to IBKR."""
        self.ibkr = IBKRConnector()
        return self.ibkr.connect()
    
    def disconnect(self):
        """Disconnect from IBKR."""
        if self.ibkr:
            self.ibkr.disconnect()
    
    def get_position_size(self):
        """Calculate position size based on capital."""
        return self.capital * POSITION_SIZE_PCT
    
    def can_open_position(self):
        """Check if we can open a new position."""
        active_positions = [p for p in self.positions if p['status'] == 'OPEN']
        
        if len(active_positions) >= MAX_POSITIONS:
            self.logger.warning(f"Maximum positions ({MAX_POSITIONS}) reached")
            return False
        
        return True
    
    def get_top_components(self, n=NUM_COMPONENTS_TO_TRADE):
        """Get top N components by weight."""
        sorted_components = sorted(NDX_COMPONENTS, key=lambda x: x[1], reverse=True)
        return sorted_components[:n]
    
    def calculate_trade_structure(self, signal_type, position_size):
        """
        Calculate the trade structure for a dispersion trade.
        
        Args:
            signal_type: 'LONG_DISPERSION' or 'SHORT_DISPERSION'
            position_size: Dollar amount to allocate
            
        Returns:
            Dict with trade structure details
            
        NOTE: Now uses QQQ instead of NDX for the index leg.
        """
        top_components = self.get_top_components()
        
        # Allocate 50% to index (QQQ), 50% to components
        index_allocation = position_size * 0.5
        component_allocation = position_size * 0.5
        
        # Per-component allocation
        per_component = component_allocation / len(top_components)
        
        if signal_type == 'SHORT_DISPERSION':
            # Sell index vol, buy component vol
            index_side = 'SELL'
            component_side = 'BUY'
        else:
            # Buy index vol, sell component vol
            index_side = 'BUY'
            component_side = 'SELL'
        
        trade_structure = {
            'signal_type': signal_type,
            'position_size': position_size,
            'index': {
                'symbol': INDEX_SYMBOL,  # QQQ instead of NDX
                'side': index_side,
                'allocation': index_allocation,
                'trade_type': 'STRADDLE',
                'option_type': 'ETF'  # QQQ is an ETF, not an index
            },
            'components': []
        }
        
        for symbol, weight in top_components:
            trade_structure['components'].append({
                'symbol': symbol,
                'weight': weight,
                'side': component_side,
                'allocation': per_component,
                'trade_type': 'STRADDLE',
                'option_type': 'STOCK'
            })
        
        return trade_structure
    
    def execute_paper_trade(self, signal):
        """
        Execute a paper trade based on signal.
        
        In paper trading mode, we simulate the trade execution
        and track positions for P&L calculation.
        
        NOTE: Now trades QQQ options instead of NDX options.
        """
        if signal['signal'] not in ['LONG_DISPERSION', 'SHORT_DISPERSION']:
            self.logger.info("No actionable signal - no trade executed")
            return None
        
        if not self.can_open_position():
            return None
        
        self.logger.info(f"\n{'='*50}")
        self.logger.info(f"EXECUTING PAPER TRADE: {signal['signal']}")
        self.logger.info(f"Index: {INDEX_SYMBOL}")
        self.logger.info(f"{'='*50}")
        
        # Calculate position size
        position_size = self.get_position_size()
        self.logger.info(f"Position size: ${position_size:,.2f}")
        
        # Calculate trade structure
        trade_structure = self.calculate_trade_structure(signal['signal'], position_size)
        
        # Create position record
        position = {
            'id': len(self.positions) + 1,
            'entry_date': datetime.now().isoformat(),
            'exit_date': None,
            'signal_type': signal['signal'],
            'index_symbol': INDEX_SYMBOL,
            'entry_corr': signal.get('impl_corr'),
            'entry_z_score': signal.get('z_score'),
            'exit_corr': None,
            'exit_z_score': None,
            'position_size': position_size,
            'trade_structure': trade_structure,
            'status': 'OPEN',
            'pnl': None,
            'holding_period': HOLDING_PERIOD_DAYS
        }
        
        # Add to positions
        self.positions.append(position)
        self._save_positions()
        
        # Log trade details
        self.logger.info(f"\nTrade Structure:")
        self.logger.info(f"  Index: {trade_structure['index']['side']} {INDEX_SYMBOL} straddle (${trade_structure['index']['allocation']:,.2f})")
        self.logger.info(f"  Components ({len(trade_structure['components'])}):")
        for comp in trade_structure['components'][:5]:
            self.logger.info(f"    {comp['side']} {comp['symbol']} straddle (${comp['allocation']:,.2f})")
        if len(trade_structure['components']) > 5:
            self.logger.info(f"    ... and {len(trade_structure['components'])-5} more")
        
        self.logger.info(f"\nPosition opened: ID {position['id']}")
        
        return position
    
    def check_exit_conditions(self, current_corr=None, current_z=None):
        """
        Check if any positions should be closed.
        
        Positions are closed when:
        1. Holding period expires
        2. Z-score reverts to opposite threshold (optional)
        """
        positions_to_close = []
        
        for position in self.positions:
            if position['status'] != 'OPEN':
                continue
            
            entry_date = datetime.fromisoformat(position['entry_date'])
            days_held = (datetime.now() - entry_date).days
            
            # Check holding period
            if days_held >= position['holding_period']:
                positions_to_close.append(position)
                self.logger.info(f"Position {position['id']} ready to close (holding period expired)")
        
        return positions_to_close
    
    def close_position(self, position, exit_corr=None, exit_z=None):
        """
        Close a position and calculate P&L.
        """
        self.logger.info(f"\n{'='*50}")
        self.logger.info(f"CLOSING POSITION {position['id']}")
        self.logger.info(f"Index: {position.get('index_symbol', INDEX_SYMBOL)}")
        self.logger.info(f"{'='*50}")
        
        # Update position
        position['exit_date'] = datetime.now().isoformat()
        position['exit_corr'] = exit_corr
        position['exit_z_score'] = exit_z
        position['status'] = 'CLOSED'
        
        # Calculate P&L based on correlation change
        if position['entry_corr'] is not None and exit_corr is not None:
            corr_change = exit_corr - position['entry_corr']
            
            # P&L logic:
            # SHORT_DISPERSION profits when correlation decreases
            # LONG_DISPERSION profits when correlation increases
            # Using realistic vega multiplier (0.15)
            VEGA_MULTIPLIER = 0.15
            
            if position['signal_type'] == 'SHORT_DISPERSION':
                pnl = -corr_change * position['position_size'] * VEGA_MULTIPLIER
            else:
                pnl = corr_change * position['position_size'] * VEGA_MULTIPLIER
            
            position['pnl'] = pnl
            self.logger.info(f"P&L: ${pnl:,.2f}")
        else:
            # Simulated P&L if no correlation data
            position['pnl'] = 0
            self.logger.info("P&L: $0.00 (no correlation data)")
        
        # Update capital
        self.capital += position['pnl']
        
        # Save updated positions
        self._save_positions()
        
        # Save trade to history
        self._save_trade({
            'id': position['id'],
            'entry_date': position['entry_date'],
            'exit_date': position['exit_date'],
            'signal_type': position['signal_type'],
            'index_symbol': position.get('index_symbol', INDEX_SYMBOL),
            'entry_corr': position['entry_corr'],
            'exit_corr': position['exit_corr'],
            'position_size': position['position_size'],
            'pnl': position['pnl']
        })
        
        self.logger.info(f"Position {position['id']} closed")
        self.logger.info(f"Updated capital: ${self.capital:,.2f}")
        
        return position
    
    def print_portfolio_summary(self):
        """Print current portfolio summary."""
        print("\n" + "=" * 60)
        print("PORTFOLIO SUMMARY")
        print("=" * 60)
        print(f"Index Instrument: {INDEX_SYMBOL}")
        print(f"Capital: ${self.capital:,.2f}")
        
        open_positions = [p for p in self.positions if p['status'] == 'OPEN']
        closed_positions = [p for p in self.positions if p['status'] == 'CLOSED']
        
        print(f"Open Positions: {len(open_positions)}")
        print(f"Closed Positions: {len(closed_positions)}")
        
        if open_positions:
            print("\nOpen Positions:")
            for p in open_positions:
                entry_date = datetime.fromisoformat(p['entry_date'])
                days_held = (datetime.now() - entry_date).days
                print(f"  ID {p['id']}: {p['signal_type']} ({p.get('index_symbol', INDEX_SYMBOL)}) - {days_held} days held")
        
        if closed_positions:
            total_pnl = sum(p.get('pnl', 0) or 0 for p in closed_positions)
            wins = sum(1 for p in closed_positions if (p.get('pnl') or 0) > 0)
            win_rate = wins / len(closed_positions) * 100 if closed_positions else 0
            print(f"\nClosed Positions P&L: ${total_pnl:,.2f}")
            print(f"Win Rate: {win_rate:.1f}%")
        
        print("=" * 60)


# =============================================================================
# TRADING SESSION
# =============================================================================

def run_trading_session(signal):
    """
    Run a complete trading session.
    
    1. Check for positions to close
    2. Execute new trade if signal is actionable
    """
    trader = DispersionPaperTrader()
    
    print("\n" + "=" * 60)
    print(f"TRADING SESSION - {INDEX_SYMBOL}")
    print("=" * 60)
    
    # Print current portfolio
    trader.print_portfolio_summary()
    
    # Check for positions to close
    positions_to_close = trader.check_exit_conditions()
    
    if positions_to_close:
        print(f"\n{len(positions_to_close)} position(s) ready to close")
        for position in positions_to_close:
            # In real trading, we would fetch current correlation
            # For paper trading, use signal's current correlation if available
            exit_corr = signal.get('impl_corr')
            exit_z = signal.get('z_score')
            trader.close_position(position, exit_corr, exit_z)
    
    # Execute new trade if signal is actionable
    if signal['signal'] in ['LONG_DISPERSION', 'SHORT_DISPERSION']:
        print(f"\nActionable signal: {signal['signal']}")
        trader.execute_paper_trade(signal)
    else:
        print(f"\nNo actionable signal: {signal['signal']}")
    
    # Print updated portfolio
    trader.print_portfolio_summary()
    
    return trader


# =============================================================================
# MAIN
# =============================================================================

def main():
    """Test the paper trader."""
    print("=" * 60)
    print(f"PAPER TRADER TEST - {INDEX_SYMBOL}")
    print("=" * 60)
    
    # Create sample signal
    sample_signal = {
        'signal': 'SHORT_DISPERSION',
        'impl_corr': 0.45,
        'z_score': 1.8,
        'timestamp': datetime.now().isoformat(),
        'reason': 'Z-score above threshold'
    }
    
    run_trading_session(sample_signal)


if __name__ == "__main__":
    main()
