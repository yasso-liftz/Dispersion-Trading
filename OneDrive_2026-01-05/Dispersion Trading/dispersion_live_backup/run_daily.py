"""
Dispersion Trading - Daily Runner
==================================

Main script to run daily for dispersion trading.

UPDATED: Now uses QQQ instead of NDX for better liquidity.

Usage:
    python run_daily.py              # Full run with IBKR
    python run_daily.py --offline    # Test mode without IBKR
    python run_daily.py --signal-only # Generate signal only, no trading
"""

import argparse
import sys
import os
from datetime import datetime

# Add current directory to path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from signal_generator import DispersionSignalGenerator, run_offline_test
from paper_trader import run_trading_session, DispersionPaperTrader
from correlation_calculator import ImpliedCorrelationCalculator
from ibkr_connector import INDEX_SYMBOL

def main():
    """Main entry point for daily dispersion trading."""
    parser = argparse.ArgumentParser(description='Dispersion Trading Daily Runner (QQQ-based)')
    parser.add_argument('--offline', action='store_true', 
                        help='Run in offline test mode (no IBKR connection)')
    parser.add_argument('--signal-only', action='store_true',
                        help='Generate signal only, do not execute trades')
    parser.add_argument('--port', type=int, default=7497,
                        help='IBKR port (7497=paper, 7496=live)')
    parser.add_argument('--check-positions', action='store_true',
                        help='Only check and close expired positions')
    
    args = parser.parse_args()
    
    print("\n" + "=" * 70)
    print("DISPERSION TRADING SYSTEM")
    print("=" * 70)
    print(f"Date: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print(f"Index: {INDEX_SYMBOL} (QQQ-based)")
    print(f"Mode: {'OFFLINE TEST' if args.offline else 'LIVE (IBKR)'}")
    print("=" * 70)
    
    # Check positions only
    if args.check_positions:
        print("\nChecking positions only...")
        trader = DispersionPaperTrader()
        trader.print_portfolio_summary()
        
        positions_to_close = trader.check_exit_conditions()
        if positions_to_close:
            print(f"\n{len(positions_to_close)} position(s) ready to close")
            for p in positions_to_close:
                trader.close_position(p)
        else:
            print("\nNo positions ready to close")
        
        trader.print_portfolio_summary()
        return
    
    # Generate signal
    if args.offline:
        signal = run_offline_test()
    else:
        generator = DispersionSignalGenerator()
        signal = generator.run()
    
    if signal is None:
        print("\nFailed to generate signal")
        return
    
    # Execute trade if not signal-only mode
    if not args.signal_only:
        print("\n" + "-" * 50)
        print("EXECUTING TRADES")
        print("-" * 50)
        run_trading_session(signal)
    else:
        print("\nSignal-only mode - no trades executed")
    
    print("\n" + "=" * 70)
    print("DAILY RUN COMPLETE")
    print("=" * 70)


if __name__ == "__main__":
    main()
