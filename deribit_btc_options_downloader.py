"""
Deribit Bitcoin Options Historical Data Downloader

This script downloads historical Bitcoin options trading data from Deribit exchange.
Data includes trade prices and volumes at daily frequency.

API Reference: https://docs.deribit.com/#public-get_last_trades_by_currency_and_time

Usage:
    # Download real data
    python deribit_btc_options_downloader.py

    # Generate sample data (for testing when API is unavailable)
    python deribit_btc_options_downloader.py --sample
"""

import requests
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
import time
import json
import sys
import random


class DeribitOptionsDownloader:
    """
    Downloads Bitcoin options trading data from Deribit exchange.
    Uses the public API endpoint for historical trades.
    """

    # Try multiple endpoints
    ENDPOINTS = [
        "https://www.deribit.com/api/v2/public",
        "https://history.deribit.com/api/v2/public",
        "https://test.deribit.com/api/v2/public"
    ]

    def __init__(self, verbose=True):
        self.session = requests.Session()
        self.base_url = None
        self.verbose = verbose
        self._find_working_endpoint()

    def _log(self, message):
        """Print message if verbose mode is enabled."""
        if self.verbose:
            print(message)

    def _find_working_endpoint(self):
        """Find a working API endpoint."""
        for endpoint in self.ENDPOINTS:
            try:
                test_url = f"{endpoint}/test"
                response = self.session.get(test_url, timeout=10)
                if response.status_code == 200:
                    self.base_url = endpoint
                    self._log(f"Connected to API: {endpoint}")
                    return True
            except requests.exceptions.RequestException:
                continue

        # Default to main endpoint
        self.base_url = self.ENDPOINTS[0]
        self._log(f"Warning: Could not verify API connectivity. Using: {self.base_url}")
        return False

    def _timestamp_to_ms(self, dt):
        """Convert datetime to milliseconds timestamp."""
        return int(dt.timestamp() * 1000)

    def _ms_to_datetime(self, ms):
        """Convert milliseconds timestamp to datetime."""
        return datetime.fromtimestamp(ms / 1000)

    def get_instruments(self, currency='BTC', kind='option', expired=False):
        """
        Get list of available instruments.

        Parameters:
        -----------
        currency : str
            Currency code (BTC, ETH)
        kind : str
            Instrument type: 'future', 'option', 'spot'
        expired : bool
            Include expired instruments

        Returns:
        --------
        list : List of instrument names
        """
        endpoint = f"{self.base_url}/get_instruments"
        params = {
            'currency': currency,
            'kind': kind,
            'expired': str(expired).lower()
        }

        try:
            response = self.session.get(endpoint, params=params, timeout=30)
            response.raise_for_status()
            result = response.json()
            if 'result' in result:
                return result['result']
            return []
        except requests.exceptions.RequestException as e:
            self._log(f"API request error: {e}")
            return []

    def get_trades_by_currency_and_time(self, currency='BTC', kind='option',
                                         start_timestamp=None, end_timestamp=None,
                                         count=10000):
        """
        Fetch trades by currency and time range.

        Parameters:
        -----------
        currency : str
            Currency code (BTC, ETH, SOL, USDC)
        kind : str
            Instrument type: 'future', 'option', 'spot', 'future_combo',
            'option_combo', 'combo', 'any'
        start_timestamp : int
            Start timestamp in milliseconds
        end_timestamp : int
            End timestamp in milliseconds
        count : int
            Number of results (max 10000)

        Returns:
        --------
        dict : API response containing trades
        """
        endpoint = f"{self.base_url}/get_last_trades_by_currency_and_time"

        params = {
            'currency': currency,
            'kind': kind,
            'start_timestamp': start_timestamp,
            'end_timestamp': end_timestamp,
            'count': count,
            'include_old': 'true'
        }

        try:
            response = self.session.get(endpoint, params=params, timeout=30)
            response.raise_for_status()
            return response.json()
        except requests.exceptions.RequestException as e:
            self._log(f"API request error: {e}")
            return None

    def download_options_data(self, start_date, end_date, currency='BTC'):
        """
        Download all Bitcoin options trades within a date range.

        Parameters:
        -----------
        start_date : str or datetime
            Start date (format: 'YYYY-MM-DD')
        end_date : str or datetime
            End date (format: 'YYYY-MM-DD')
        currency : str
            Currency (default: 'BTC')

        Returns:
        --------
        pd.DataFrame : DataFrame containing all trades
        """
        # Convert string dates to datetime if needed
        if isinstance(start_date, str):
            start_date = datetime.strptime(start_date, '%Y-%m-%d')
        if isinstance(end_date, str):
            end_date = datetime.strptime(end_date, '%Y-%m-%d')

        # Add one day to end_date to include the full day
        end_date_extended = end_date + timedelta(days=1)

        start_ts = self._timestamp_to_ms(start_date)
        end_ts = self._timestamp_to_ms(end_date_extended)

        all_trades = []
        current_end_ts = end_ts

        self._log(f"Downloading {currency} options data from {start_date.date()} to {end_date.date()}")
        self._log("-" * 60)

        batch_count = 0
        max_retries = 3

        while current_end_ts > start_ts:
            batch_count += 1
            self._log(f"Fetching batch {batch_count}...")

            result = None
            for retry in range(max_retries):
                result = self.get_trades_by_currency_and_time(
                    currency=currency,
                    kind='option',
                    start_timestamp=start_ts,
                    end_timestamp=current_end_ts,
                    count=10000
                )

                if result is not None:
                    break

                if retry < max_retries - 1:
                    wait_time = 2 ** retry
                    self._log(f"  Retry {retry + 1}/{max_retries - 1} in {wait_time}s...")
                    time.sleep(wait_time)

            if result is None or 'result' not in result:
                self._log("Error fetching data after retries")
                break

            trades = result['result'].get('trades', [])

            if not trades:
                self._log("No more trades found")
                break

            self._log(f"  Retrieved {len(trades)} trades")
            all_trades.extend(trades)

            # Update end timestamp for next batch (use oldest trade timestamp)
            oldest_ts = min(t['timestamp'] for t in trades)

            if oldest_ts >= current_end_ts:
                break

            current_end_ts = oldest_ts

            # Rate limiting: be respectful to the API
            time.sleep(0.5)

            # Check if we have more data
            if not result['result'].get('has_more', False):
                break

        if not all_trades:
            self._log("No trades found in the specified date range")
            return pd.DataFrame()

        self._log(f"\nTotal trades downloaded: {len(all_trades)}")

        # Convert to DataFrame
        df = pd.DataFrame(all_trades)

        return df

    def process_trades_to_daily(self, df):
        """
        Aggregate trade data to daily frequency.

        Parameters:
        -----------
        df : pd.DataFrame
            Raw trades DataFrame

        Returns:
        --------
        pd.DataFrame : Daily aggregated data
        """
        if df.empty:
            return df

        df = df.copy()

        # Convert timestamp to datetime
        df['datetime'] = pd.to_datetime(df['timestamp'], unit='ms')
        df['date'] = df['datetime'].dt.date

        # Extract option details from instrument name
        # Format: BTC-DDMMMYY-STRIKE-C/P (e.g., BTC-31JAN26-100000-C)
        df['instrument_name'] = df['instrument_name'].astype(str)

        # Calculate trade value in USD
        df['trade_value_usd'] = df['price'] * df['amount'] * df['index_price']

        # Group by date and instrument for daily summary
        daily_by_instrument = df.groupby(['date', 'instrument_name']).agg({
            'price': ['mean', 'min', 'max', 'first', 'last', 'count'],
            'amount': 'sum',
            'trade_value_usd': 'sum',
            'index_price': 'mean',
            'iv': 'mean',
            'direction': lambda x: (x == 'buy').sum()  # Count of buy trades
        }).round(6)

        # Flatten column names
        daily_by_instrument.columns = [
            'avg_price', 'min_price', 'max_price', 'open_price', 'close_price',
            'trade_count', 'total_volume', 'total_value_usd', 'avg_index_price',
            'avg_iv', 'buy_count'
        ]

        daily_by_instrument['sell_count'] = daily_by_instrument['trade_count'] - daily_by_instrument['buy_count']
        daily_by_instrument = daily_by_instrument.reset_index()

        return daily_by_instrument

    def get_daily_market_summary(self, df):
        """
        Create overall daily market summary across all options.

        Parameters:
        -----------
        df : pd.DataFrame
            Raw trades DataFrame

        Returns:
        --------
        pd.DataFrame : Daily market summary
        """
        if df.empty:
            return df

        df = df.copy()

        # Convert timestamp to datetime
        df['datetime'] = pd.to_datetime(df['timestamp'], unit='ms')
        df['date'] = df['datetime'].dt.date
        df['trade_value_usd'] = df['price'] * df['amount'] * df['index_price']

        # Parse option type (Call/Put) from instrument name
        df['option_type'] = df['instrument_name'].apply(
            lambda x: 'Call' if x.endswith('-C') else 'Put' if x.endswith('-P') else 'Unknown'
        )

        # Daily market summary
        daily_summary = df.groupby('date').agg({
            'amount': 'sum',
            'trade_value_usd': 'sum',
            'timestamp': 'count',
            'instrument_name': 'nunique',
            'index_price': 'mean',
            'iv': 'mean'
        }).round(4)

        daily_summary.columns = [
            'total_volume_btc', 'total_value_usd', 'total_trades',
            'unique_instruments', 'avg_btc_index', 'avg_iv'
        ]

        # Add call/put breakdown
        call_put_volume = df.groupby(['date', 'option_type'])['amount'].sum().unstack(fill_value=0)
        if 'Call' in call_put_volume.columns:
            daily_summary['call_volume'] = call_put_volume['Call']
        if 'Put' in call_put_volume.columns:
            daily_summary['put_volume'] = call_put_volume['Put']

        # Calculate put/call ratio
        if 'call_volume' in daily_summary.columns and 'put_volume' in daily_summary.columns:
            daily_summary['put_call_ratio'] = np.where(
                daily_summary['call_volume'] > 0,
                daily_summary['put_volume'] / daily_summary['call_volume'],
                np.nan
            )
            daily_summary['put_call_ratio'] = daily_summary['put_call_ratio'].round(4)

        daily_summary = daily_summary.reset_index()

        return daily_summary


def generate_sample_data(start_date, end_date, num_trades_per_day=500):
    """
    Generate sample Bitcoin options trading data for testing.

    Parameters:
    -----------
    start_date : str
        Start date (format: 'YYYY-MM-DD')
    end_date : str
        End date (format: 'YYYY-MM-DD')
    num_trades_per_day : int
        Approximate number of trades to generate per day

    Returns:
    --------
    pd.DataFrame : Sample trades data
    """
    np.random.seed(42)

    start = datetime.strptime(start_date, '%Y-%m-%d')
    end = datetime.strptime(end_date, '%Y-%m-%d')

    # Generate date range
    dates = pd.date_range(start=start, end=end, freq='D')

    # Sample expiration dates
    expirations = ['3JAN26', '10JAN26', '17JAN26', '31JAN26', '28FEB26', '28MAR26']

    # Sample strike prices
    strikes = [80000, 85000, 90000, 95000, 100000, 105000, 110000, 115000, 120000]

    # Option types
    option_types = ['C', 'P']

    all_trades = []
    trade_id = 1000000

    # Base BTC price around $95,000
    base_btc_price = 95000

    for date in dates:
        # BTC price variation per day
        daily_btc_change = np.random.uniform(-0.02, 0.02)
        btc_price = base_btc_price * (1 + daily_btc_change)
        base_btc_price = btc_price  # Carry forward

        # Number of trades for this day
        n_trades = int(num_trades_per_day * np.random.uniform(0.7, 1.3))

        for _ in range(n_trades):
            # Random time during the day
            hour = np.random.randint(0, 24)
            minute = np.random.randint(0, 60)
            second = np.random.randint(0, 60)
            trade_time = date + timedelta(hours=hour, minutes=minute, seconds=second)
            timestamp = int(trade_time.timestamp() * 1000)

            # Random option parameters
            expiration = random.choice(expirations)
            strike = random.choice(strikes)
            opt_type = random.choice(option_types)

            instrument_name = f"BTC-{expiration}-{strike}-{opt_type}"

            # Calculate theoretical option price (simplified)
            moneyness = btc_price / strike
            if opt_type == 'C':
                intrinsic = max(0, btc_price - strike)
            else:
                intrinsic = max(0, strike - btc_price)

            # Time value and IV
            iv = np.random.uniform(0.4, 0.9)  # 40-90% IV
            time_value = btc_price * 0.01 * np.random.uniform(0.5, 2)

            price = (intrinsic + time_value) / btc_price  # Price in BTC
            price = max(0.0001, price)  # Minimum price

            # Trade amount
            amount = np.random.uniform(0.1, 10)

            trade = {
                'trade_seq': trade_id,
                'trade_id': str(trade_id),
                'timestamp': timestamp,
                'tick_direction': random.choice([0, 1, 2, 3]),
                'price': round(price, 6),
                'mark_price': round(price * np.random.uniform(0.98, 1.02), 6),
                'iv': round(iv * 100, 2),  # IV in percentage
                'instrument_name': instrument_name,
                'index_price': round(btc_price, 2),
                'direction': random.choice(['buy', 'sell']),
                'amount': round(amount, 2)
            }

            all_trades.append(trade)
            trade_id += 1

    df = pd.DataFrame(all_trades)
    df = df.sort_values('timestamp').reset_index(drop=True)

    return df


def main(use_sample=False):
    """
    Main function to download and process Deribit Bitcoin options data.

    Parameters:
    -----------
    use_sample : bool
        If True, generate sample data instead of downloading from API
    """
    # Configuration
    START_DATE = '2026-01-01'
    END_DATE = '2026-01-03'
    CURRENCY = 'BTC'

    print("=" * 60)
    print("Deribit Bitcoin Options Data Downloader")
    print("=" * 60)
    print(f"Period: {START_DATE} to {END_DATE}")
    print(f"Currency: {CURRENCY}")
    if use_sample:
        print("Mode: SAMPLE DATA (for testing)")
    else:
        print("Mode: LIVE API")
    print("=" * 60)
    print()

    if use_sample:
        # Generate sample data
        print("Generating sample trading data...")
        trades_df = generate_sample_data(START_DATE, END_DATE, num_trades_per_day=500)
        print(f"Generated {len(trades_df)} sample trades")
    else:
        # Initialize downloader and fetch real data
        downloader = DeribitOptionsDownloader()
        trades_df = downloader.download_options_data(START_DATE, END_DATE, CURRENCY)

    if trades_df.empty:
        print("\nNo data available for the specified period.")
        print("Note: The date range might be in the future or data might not be available yet.")
        print("\nTip: Use --sample flag to generate sample data for testing:")
        print("     python deribit_btc_options_downloader.py --sample")
        return None, None, None

    # Create downloader instance for processing (if not already created)
    if use_sample:
        downloader = DeribitOptionsDownloader(verbose=False)

    # Process to daily frequency by instrument
    print("\nProcessing data to daily frequency...")
    daily_by_instrument = downloader.process_trades_to_daily(trades_df)

    # Get daily market summary
    daily_summary = downloader.get_daily_market_summary(trades_df)

    # Save to CSV files
    mode_suffix = "_sample" if use_sample else ""
    raw_file = f'deribit_btc_options_raw_trades_{START_DATE}_to_{END_DATE}{mode_suffix}.csv'
    daily_file = f'deribit_btc_options_daily_{START_DATE}_to_{END_DATE}{mode_suffix}.csv'
    summary_file = f'deribit_btc_options_daily_summary_{START_DATE}_to_{END_DATE}{mode_suffix}.csv'

    trades_df.to_csv(raw_file, index=False)
    daily_by_instrument.to_csv(daily_file, index=False)
    daily_summary.to_csv(summary_file, index=False)

    print(f"\nData saved to:")
    print(f"  - Raw trades: {raw_file}")
    print(f"  - Daily by instrument: {daily_file}")
    print(f"  - Daily summary: {summary_file}")

    # Display summary statistics
    print("\n" + "=" * 60)
    print("Data Summary")
    print("=" * 60)

    # Add datetime column if not present
    if 'datetime' not in trades_df.columns:
        trades_df['datetime'] = pd.to_datetime(trades_df['timestamp'], unit='ms')

    print(f"Total raw trades: {len(trades_df):,}")
    print(f"Unique instruments: {trades_df['instrument_name'].nunique():,}")
    print(f"Date range in data: {trades_df['datetime'].min()} to {trades_df['datetime'].max()}")

    print("\nDaily Market Summary:")
    print("-" * 60)
    print(daily_summary.to_string(index=False))

    print("\nSample of Daily Data by Instrument (first 10 rows):")
    print("-" * 60)
    print(daily_by_instrument.head(10).to_string(index=False))

    return trades_df, daily_by_instrument, daily_summary


if __name__ == "__main__":
    # Check for --sample flag
    use_sample = '--sample' in sys.argv

    result = main(use_sample=use_sample)
    if result[0] is not None:
        trades_df, daily_df, summary_df = result
