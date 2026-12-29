"""
Brazilian Freight Prices Extractor

This module extracts freight prices data from CONAB (Companhia Nacional de Abastecimento).
The data includes transportation costs between origin and destination cities,
with information about distance, freight value per ton, and freight value per ton-km.

Data source: https://portaldeinformacoes.conab.gov.br/downloads/arquivos/Frete.txt
"""

import pandas as pd
import numpy as np
import warnings
import logging
import os
import requests
import sys
from pathlib import Path
import urllib3
from io import StringIO
from typing import Optional

# Import the utility functions
from import_utils import ensure_datasets_dir, save_dataset

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from offline_io import track_run, record_series  # noqa: E402
OFFLINE_ENABLED = True

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Suppress warnings
warnings.filterwarnings("ignore")
warnings.simplefilter(action='ignore', category=FutureWarning)

OBSERVATION_KEY = ['Date', 'Route', 'Source_Type']


def retain_freight_history(previous: pd.DataFrame, current: pd.DataFrame) -> pd.DataFrame:
    if previous.empty:
        return current
    if set(previous.columns) != set(current.columns) or any(frame.duplicated(OBSERVATION_KEY).any()
                                                            for frame in (previous, current)):
        raise ValueError('Freight history has incompatible columns or duplicate route observations')
    return (pd.concat([previous, current], ignore_index=True)
            .drop_duplicates(OBSERVATION_KEY, keep='last')
            .sort_values(['Date', 'Origin_State', 'Origin_City', 'Destination_State', 'Destination_City', 'Source_Type'])
            .reset_index(drop=True))

def ensure_cache_dir() -> Path:
    """Ensure the cache directory exists and return its path"""
    cache_path = Path('extractors/cache')
    cache_path.mkdir(parents=True, exist_ok=True)
    return cache_path

class BrazilFreightPricesExtractor:
    """Extracts freight prices data from CONAB portal"""
    
    def __init__(self):
        """Initialize the extractor"""
        self.base_url = 'https://portaldeinformacoes.conab.gov.br/downloads/arquivos/Frete.txt'
        self.filename = 'BR_FREIGHT_PRICES.csv'
        self.cache_dir = ensure_cache_dir()
        self.session = requests.Session()
        self.session.verify=True  # Skip SSL verification if needed
        
        # Set headers for better compatibility
        self.session.headers.update({
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36'
        })
        
        # Map data source types to English
        self.source_mapping = {
            'PESQUISA': 'Survey',
            'CONTRATO': 'Contract'
        }
        
    def _download_data(self) -> pd.DataFrame:
        """
        Download the freight data from CONAB portal
        
        Returns:
            DataFrame with raw freight data
            
        Raises:
            ValueError: If download fails
        """
        try:
            logger.info(f"Downloading freight data from {self.base_url}")
            
            response = self.session.get(self.base_url)
            response.raise_for_status()
            
            # The data comes as a semicolon-separated CSV with Latin-1 encoding
            content = response.content.decode('latin-1')
            
            # Parse the CSV data
            df = pd.read_csv(StringIO(content), sep=';')
            
            logger.info(f"Downloaded {len(df)} freight price records from CONAB")
            return df
            
        except Exception as e:
            raise ValueError(f"Failed to download data from {self.base_url}: {str(e)}")
            
    def _clean_and_transform_data(self, df: pd.DataFrame) -> pd.DataFrame:
        """
        Clean and transform the raw freight data into the expected format
        
        Args:
            df: Raw DataFrame from CONAB
            
        Returns:
            Cleaned and transformed DataFrame
        """
        try:
            # Create a copy to avoid modifying the original
            result = df.copy()
            
            # Rename columns to English and standardize names
            column_mapping = {
                'dsc_fonte': 'Source_Type',
                'municipio_origem': 'Origin_City',
                'cod_ibge_origem': 'Origin_IBGE_Code',
                'uf_origem': 'Origin_State', 
                'municipio_destino': 'Destination_City',
                'cod_ibge_destino': 'Destination_IBGE_Code',
                'uf_destino': 'Destination_State',
                'ano': 'Year',
                'mes': 'Month',
                'distancia_km': 'Distance_KM',
                'valor_frete_tonelada': 'Freight_Value_Per_Ton',
                'valor_tonelada_km': 'Freight_Value_Per_Ton_KM'
            }
            
            result = result.rename(columns=column_mapping)
            
            # Clean and standardize text fields
            text_columns = ['Origin_City', 'Destination_City', 'Origin_State', 'Destination_State']
            for col in text_columns:
                if col in result.columns:
                    result[col] = result[col].str.strip()
                    result[col] = result[col].str.upper()
            
            # Map source types to English
            if 'Source_Type' in result.columns:
                result['Source_Type'] = result['Source_Type'].str.strip()
                result['Source_Type_EN'] = result['Source_Type'].map(self.source_mapping)
                result['Source_Type_EN'] = result['Source_Type_EN'].fillna(result['Source_Type'])
            
            # Convert numeric columns
            numeric_columns = ['Year', 'Month', 'Distance_KM', 'Freight_Value_Per_Ton', 'Freight_Value_Per_Ton_KM']
            for col in numeric_columns:
                if col in result.columns:
                    # Handle decimal comma format common in Brazilian data
                    if result[col].dtype == 'object':
                        result[col] = result[col].astype(str).str.replace(',', '.', regex=False)
                    result[col] = pd.to_numeric(result[col], errors='coerce')
            
            # Convert IBGE codes to integers
            ibge_columns = ['Origin_IBGE_Code', 'Destination_IBGE_Code']
            for col in ibge_columns:
                if col in result.columns:
                    result[col] = pd.to_numeric(result[col], errors='coerce').astype('Int64')
            
            # Filter out rows with invalid data
            result = result.dropna(subset=['Year', 'Month', 'Distance_KM', 'Freight_Value_Per_Ton'])
            result = result[result['Year'] > 0]
            result = result[result['Month'].between(1, 12)]
            result = result[result['Distance_KM'] > 0]
            result = result[result['Freight_Value_Per_Ton'] > 0]
            
            # Create a proper date column
            result['Date'] = pd.to_datetime(dict(year=result['Year'], month=result['Month'], day=1))
            
            # Create route identifier for easier analysis
            result['Route'] = result['Origin_City'] + ' (' + result['Origin_State'] + ') → ' + \
                             result['Destination_City'] + ' (' + result['Destination_State'] + ')'
            
            # Reorder columns for better readability
            final_columns = [
                'Year', 'Month', 'Date', 'Source_Type', 'Source_Type_EN',
                'Origin_City', 'Origin_State', 'Origin_IBGE_Code',
                'Destination_City', 'Destination_State', 'Destination_IBGE_Code',
                'Route', 'Distance_KM', 'Freight_Value_Per_Ton', 'Freight_Value_Per_Ton_KM'
            ]
            
            # Only include columns that exist in the data
            available_columns = [col for col in final_columns if col in result.columns]
            result = result[available_columns].copy()
            
            # Sort by year, month, origin, destination
            result = result.sort_values(['Year', 'Month', 'Origin_State', 'Origin_City', 
                                       'Destination_State', 'Destination_City']).reset_index(drop=True)
            
            logger.info(f"Cleaned freight data: {len(result)} records across {result['Route'].nunique()} unique routes")
            logger.info(f"Data spans from {result['Year'].min()}-{result['Month'].min():02d} to {result['Year'].max()}-{result['Month'].max():02d}")
            
            return result
            
        except Exception as e:
            raise ValueError(f"Failed to clean and transform freight data: {str(e)}")
            
    def extract(self) -> pd.DataFrame:
        """
        Extract freight prices data from CONAB portal.
        
        Returns:
            pd.DataFrame: Cleaned DataFrame with freight prices data
        """
        try:
            # Download the data
            raw_data = self._download_data()
            
            # Clean and transform the data
            result = self._clean_and_transform_data(raw_data)
            
            if result.empty:
                raise ValueError("No valid freight data found after cleaning")
            
            # Replace infinite values with NaN
            result = result.replace([np.inf, -np.inf], np.nan)
            
            # Fill NaN values with appropriate defaults for numeric columns
            numeric_columns = result.select_dtypes(include=[np.number]).columns
            result[numeric_columns] = result[numeric_columns].fillna(0)
            
            logger.info(f"Successfully extracted {len(result)} freight price records")
            
            return result
            
        except Exception as e:
            logger.error(f"Freight data extraction failed: {str(e)}")
            raise ValueError(f"Freight data extraction failed: {str(e)}")
            
    def save(self, df: pd.DataFrame) -> None:
        """
        Save extracted freight data to CSV in the directory specified by utils.
        
        Args:
            df: DataFrame to save
        """
        try:
            # Use the imported save_dataset from import_utils
            save_dataset(df, self.filename, index=False)
            logger.info(f"Saved {len(df)} freight price records to {self.filename}")
            
        except Exception as e:
            raise ValueError(f"Failed to save freight data: {str(e)}")

def run():
    """Entry point for the extractor"""
    with track_run("br_freight_prices") as stats:
        try:
            extractor = BrazilFreightPricesExtractor()
            retained_path = ensure_datasets_dir() / extractor.filename
            retained = pd.read_csv(retained_path, parse_dates=['Date']) if retained_path.is_file() else pd.DataFrame()
            restore_from = os.getenv('CONAB_FREIGHT_RETAINED_CSV')
            if restore_from:
                if retained.empty:
                    raise ValueError('Freight recovery requires a current validated dataset')
                previous = pd.read_csv(restore_from, parse_dates=['Date'])
                df = retain_freight_history(previous, retained)
                logger.info('Restored %d retained route observations', len(df) - len(retained))
            else:
                df = retain_freight_history(retained, extractor.extract())
            extractor.save(df)

            # Compatibility conversion: each record is (date, route, source-type) with freight
            # value per ton. dims also carries the per-row Distance_KM,
            # Freight_Value_Per_Ton_KM, and IBGE codes the dashboard's per-km
            # charts depend on.
            if df is not None and not df.empty:
                def _ibge(v):
                    try:
                        return int(v) if pd.notna(v) else None
                    except Exception:
                        return None

                def _num(v):
                    try:
                        f = float(v)
                        return None if pd.isna(f) else f
                    except Exception:
                        return None

                def _build_dims(r):
                    return {
                        "origin_city":              str(r.get("Origin_City") or ""),
                        "origin_state":             str(r.get("Origin_State") or ""),
                        "origin_ibge_code":         _ibge(r.get("Origin_IBGE_Code")),
                        "destination_city":         str(r.get("Destination_City") or ""),
                        "destination_state":        str(r.get("Destination_State") or ""),
                        "destination_ibge_code":    _ibge(r.get("Destination_IBGE_Code")),
                        "distance_km":              _num(r.get("Distance_KM")),
                        "freight_value_per_ton_km": _num(r.get("Freight_Value_Per_Ton_KM")),
                        "source_type":              str(r.get("Source_Type_EN") or r.get("Source_Type") or ""),
                    }

                long = df.copy()
                long["date"] = pd.to_datetime(long["Date"]).dt.date
                long["value"] = pd.to_numeric(long["Freight_Value_Per_Ton"], errors="coerce")
                long["dims"] = long.apply(_build_dims, axis=1)
                long = long.dropna(subset=["value"])[["date", "value", "dims"]]
                if not long.empty:
                    result = record_series(long, series_id="BR_FREIGHT_PRICES", run_id=stats["run_id"])
                    stats["rows_written"] += result.rows_written
                    stats["rows_added"]   += result.rows_added
                    stats["rows_revised"] += result.rows_revised
                    logger.info(
                        f"Compatibility hook: processed {result.rows_written}, added {result.rows_added}, "
                        f"revised {result.rows_revised}"
                    )

            return df
        except Exception as e:
            logger.error(f"Error running Brazil freight prices extractor: {str(e)}")
            raise

if __name__ == '__main__':
    run()
