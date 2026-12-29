import pandas as pd
import warnings
import logging
import sys
from pathlib import Path
import ssl
import http.client as http
from datetime import datetime
import time
import concurrent.futures
from functools import lru_cache
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
import gc
import os
import random
import re

# Additional imports for better download tracking
from io import BytesIO
from email.utils import parsedate_to_datetime
import threading

# Try to import from extractors.utils first, then fall back to utils
try:
    from extractors.utils import save_dataset, ensure_datasets_dir
except ImportError:
    from import_utils import save_dataset, ensure_datasets_dir

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from offline_io import track_run, record_series  # noqa: E402
OFFLINE_ENABLED = True

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Suppress warnings
warnings.filterwarnings("ignore")
warnings.simplefilter(action='ignore', category=FutureWarning)

# Configure SSL and HTTP

http.HTTPConnection._http_vsn = 10
http.HTTPConnection._http_vsn_str = 'HTTP/1.0'

# Configure session with retry strategy and anti-detection
def create_session(randomize=True):
    session = requests.Session()
    
    # Randomize user agents to appear more diverse
    user_agents = [
        'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
        'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
        'Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
        'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Safari/605.1.15',
        'Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:121.0) Gecko/20100101 Firefox/121.0',
        'Mozilla/5.0 (Macintosh; Intel Mac OS X 10.15; rv:121.0) Gecko/20100101 Firefox/121.0'
    ]
    
    selected_ua = random.choice(user_agents) if randomize else user_agents[0]
    
    # Add comprehensive browser-like headers with randomization
    headers = {
        'User-Agent': selected_ua,
        'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7',
        'Accept-Language': 'en-US,en;q=0.9,pt;q=0.8',
        'Accept-Encoding': 'gzip, deflate, br',
        'DNT': '1',
        'Connection': 'keep-alive',
        'Upgrade-Insecure-Requests': '1',
        'Sec-Fetch-Dest': 'document',
        'Sec-Fetch-Mode': 'navigate',
        'Sec-Fetch-Site': 'none',
        'Sec-Fetch-User': '?1',
        'Cache-Control': 'max-age=0'
    }
    
    # Add some randomization to headers
    if randomize:
        if random.choice([True, False]):
            headers['Accept-Language'] = random.choice([
                'en-US,en;q=0.9,pt;q=0.8',
                'pt-BR,pt;q=0.9,en;q=0.8',
                'en-US,en;q=0.9',
                'pt-BR,pt;q=0.9,en-US;q=0.8,en;q=0.7'
            ])
    
    session.headers.update(headers)
    
    retries = Retry(total=3,
                   backoff_factor=3.0,
                   status_forcelist=[500, 502, 503, 504, 429])
    session.mount('https://', HTTPAdapter(max_retries=retries, pool_connections=5, pool_maxsize=5))
    session.mount('http://', HTTPAdapter(max_retries=retries, pool_connections=5, pool_maxsize=5))
    return session

def ensure_dir(path: Path) -> Path:
    """Ensure a directory exists and return its path"""
    path.mkdir(parents=True, exist_ok=True)
    return path

def ensure_temp_dir() -> Path:
    """Ensure the temp directory exists and return its path"""
    return ensure_dir(Path('temp'))


def load_ncm_grouping(path: Path) -> pd.DataFrame:
    """Read NCM codes, including Excel literal formulas without cached values."""
    grouping = pd.read_excel(path)
    missing = grouping['CO_NCM'].isna()
    if missing.any():
        from openpyxl import load_workbook

        workbook = load_workbook(path, read_only=True, data_only=False)
        try:
            sheet = workbook.worksheets[0]
            column = grouping.columns.get_loc('CO_NCM') + 1
            for index in grouping.index[missing]:
                value = sheet.cell(row=int(index) + 2, column=column).value
                # Only literal codes are supported; never evaluate Excel formulas.
                match = re.fullmatch(r'=\s*(?:"([0-9]{1,8})"|([0-9]{1,8}))\s*', str(value))
                if match:
                    grouping.at[index, 'CO_NCM'] = int(match.group(1) or match.group(2))
        finally:
            workbook.close()

    codes = pd.to_numeric(grouping['CO_NCM'], errors='coerce')
    invalid = codes.isna() | codes.le(0) | codes.mod(1).ne(0)
    if invalid.any():
        rows = [int(index) + 2 for index in grouping.index[invalid]]
        raise ValueError(f'Invalid or unresolved NCM codes in {path}, Excel rows {rows}')
    grouping['CO_NCM'] = codes.astype('int64')
    return grouping


class BrazilTradeExtractor:
    def __init__(self, skip_download=False):
        self.base_url = 'https://balanca.mdic.gov.br/balanca/bd/comexstat-bd/ncm'
        self.country_url = 'https://balanca.mdic.gov.br/balanca/bd/tabelas/PAIS.csv'
        self.main_site = 'https://balanca.mdic.gov.br/'
        self.temp_dir = ensure_temp_dir()
        self.skip_download = skip_download
        # Use the imported ensure_datasets_dir function
        try:
            from extractors.utils import ensure_datasets_dir as imported_ensure_datasets_dir
            self.datasets_dir = imported_ensure_datasets_dir()
        except ImportError:
            from import_utils import ensure_datasets_dir as imported_ensure_datasets_dir
            self.datasets_dir = imported_ensure_datasets_dir()
        
        self.current_year = datetime.now().year
        self.start_year = int(os.environ.get("TRADE_START_YEAR", "1997"))
        self.max_retries = 5
        self.retry_delay = 15  # seconds (increased for 403 errors)
        self.chunk_size = 100000  # Number of rows to process at a time
        
        # Load grouping files
        self.ncm_grouping = load_ncm_grouping(Path('groupings/CO_NCM.xlsx'))
        self.session = None  # Will be created fresh for each download
        # Cache of remote Last-Modified timestamps, keyed by URL, so a year is
        # HEADed at most once per run (freshness check + post-save stamping).
        self._remote_ts_cache = {}
        self._remote_ts_lock = threading.Lock()
        
        logger.info(f"Initialized Brazilian Trade Extractor")
        logger.info(f"Current year: {self.current_year}")
        logger.info(f"Skip download mode: {self.skip_download}")
        logger.info(f"NCM grouping file loaded with {len(self.ncm_grouping)} records")
        logger.info(f"Datasets directory: {self.datasets_dir}")

    def _get_fresh_session(self):
        """Get a fresh session with randomized properties"""
        if self.session:
            self.session.close()
        self.session = create_session(randomize=True)
        return self.session

    def _simulate_human_behavior(self):
        """Add random delays to simulate human browsing behavior"""
        delay = random.uniform(2, 8)  # Random delay between 2-8 seconds
        logger.info(f"Simulating human behavior with {delay:.1f}s delay")
        time.sleep(delay)

    def _visit_main_site(self, session):
        """Visit the main site first to establish session and cookies"""
        try:
            logger.info("Visiting main site to establish session")
            response = session.get(self.main_site, timeout=30)
            response.raise_for_status()
            logger.info(f"Successfully visited main site, status: {response.status_code}")
            
            # Add a small delay
            time.sleep(random.uniform(1, 3))
            
            # Visit the download page to make it look more natural
            download_page = 'https://balanca.mdic.gov.br/balanca/bd/comexstat-bd'
            response = session.get(download_page, timeout=30)
            if response.status_code == 200:
                logger.info("Successfully visited download page")
            
            return True
        except Exception as e:
            logger.warning(f"Failed to visit main site: {str(e)}")
            return False

    def _try_alternative_download_method(self, url: str, file_path: Path, description: str) -> bool:
        """Try downloading using curl as a fallback.

        Side effect: sets self._last_curl_was_403 to True iff curl reported a
        403/blocked response. Used by callers to decide whether to escalate to
        wget (only worth retrying for blocks, not transient connection resets).
        """
        self._last_curl_was_403 = False
        try:
            logger.info(f"Trying alternative download method for {description}")

            # -f: fail on HTTP errors (returns 22) so we can distinguish 403 from connection errors.
            # -w: emit final HTTP status to stdout for inspection.
            curl_command = [
                'curl', '-fsSL', '-o', str(file_path),
                '-w', '%{http_code}',
                '-H', 'User-Agent: Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
                '-H', 'Accept: text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
                '-H', 'Accept-Language: en-US,en;q=0.5',
                '-H', 'Accept-Encoding: gzip, deflate',
                '-H', 'Connection: keep-alive',
                '-H', 'Referer: https://balanca.mdic.gov.br/',
                '--compressed',
                '--max-time', '600',  # 10 minutes timeout
                '--retry', '3',
                '--retry-delay', '5',
                # The origin resets connections mid-transfer (curl 56). Without
                # this, --retry ignores that class of failure and the file drops
                # through to the requests path, which cannot reach this host at all.
                '--retry-all-errors',
                url
            ]

            import subprocess
            result = subprocess.run(curl_command, capture_output=True, text=True, timeout=900)

            if result.returncode == 0 and file_path.exists() and file_path.stat().st_size > 1000:
                logger.info(f"Successfully downloaded {description} using curl")
                return True

            # Detect 403/blocked from curl output (with -f, returncode 22 == HTTP error).
            combined = (result.stdout or '') + (result.stderr or '')
            if '403' in combined or 'Forbidden' in combined:
                self._last_curl_was_403 = True
                logger.warning(f"Curl got 403/blocked for {description}: {result.stderr.strip()[:200]}")
            else:
                logger.warning(f"Curl download failed (transient/connection): {result.stderr.strip()[:200]}")
            return False

        except Exception as e:
            logger.error(f"Alternative download method failed: {str(e)}")
            return False

    def _try_wget_download(self, url: str, file_path: Path, description: str) -> bool:
        """Try downloading using wget as another fallback"""
        try:
            logger.info(f"Trying wget download for {description}")
            
            wget_command = [
                'wget', '-O', str(file_path),
                '--user-agent=Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
                '--header=Accept: text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
                '--header=Accept-Language: en-US,en;q=0.5',
                '--header=Referer: https://balanca.mdic.gov.br/',

                '--timeout=600',  # 10 minutes timeout
                '--tries=3',
                '--waitretry=5',
                url
            ]
            
            import subprocess
            result = subprocess.run(wget_command, capture_output=True, text=True, timeout=300)
            
            if result.returncode == 0 and file_path.exists() and file_path.stat().st_size > 1000:
                logger.info(f"Successfully downloaded {description} using wget")
                return True
            else:
                logger.warning(f"Wget download failed: {result.stderr}")
                return False
                
        except Exception as e:
            logger.error(f"Wget download method failed: {str(e)}")
            return False

    def _download_with_progress_tracking(self, url: str, file_path: Path, description: str = "") -> bool:
        """Download file with progress tracking and completion detection"""
        max_attempts = 3
        
        for attempt in range(max_attempts):
            try:
                logger.info(f"Starting streaming download: {description} (attempt {attempt + 1})")
                
                # Get fresh session for each attempt
                session = self._get_fresh_session()
                
                # Visit main site first to establish session
                self._visit_main_site(session)
                
                # Simulate human behavior before request
                self._simulate_human_behavior()
                
                # Update headers for this specific request with randomization
                headers = {
                    'Referer': 'https://balanca.mdic.gov.br/',
                    'Origin': 'https://balanca.mdic.gov.br',
                    'Cache-Control': random.choice(['no-cache', 'max-age=0', 'no-store']),
                    'Pragma': random.choice(['no-cache', ''])
                }
                
                # Remove empty headers
                headers = {k: v for k, v in headers.items() if v}
                
                logger.info(f"Making request to: {url}")
                
                # Make request with streaming enabled and no timeout
                response = session.get(url, stream=True, headers=headers, timeout=None)
                
                logger.info(f"Response status: {response.status_code}")
                logger.info(f"Response headers: {dict(response.headers)}")
                
                # Check if we got blocked
                if response.status_code == 403:
                    logger.warning(f"Got 403 status code for {description}")
                    if attempt < max_attempts - 1:
                        # Wait longer before retry
                        wait_time = random.uniform(30, 60)
                        logger.info(f"Waiting {wait_time:.1f}s before retry due to 403")
                        time.sleep(wait_time)
                        continue
                    return False
                
                response.raise_for_status()
                
                # Get content length if available
                content_length = response.headers.get('content-length')
                if content_length:
                    total_size = int(content_length)
                    logger.info(f"Expected file size: {total_size / (1024*1024):.2f} MB")
                else:
                    total_size = None
                    logger.info("File size unknown, will track by activity")
                
                # Download with progress tracking
                downloaded_size = 0
                last_activity_time = time.time()
                chunk_size = 8192
                inactive_threshold = 60  # seconds without data before considering stalled
                
                with open(file_path, 'wb') as f:
                    for chunk in response.iter_content(chunk_size=chunk_size):
                        if chunk:
                            f.write(chunk)
                            downloaded_size += len(chunk)
                            last_activity_time = time.time()
                            
                            # Log progress every 10MB
                            if downloaded_size % (10 * 1024 * 1024) < chunk_size and downloaded_size > 10 * 1024 * 1024:
                                if total_size:
                                    progress = (downloaded_size / total_size) * 100
                                    logger.info(f"Downloaded {downloaded_size / (1024*1024):.2f} MB ({progress:.1f}%)")
                                else:
                                    logger.info(f"Downloaded {downloaded_size / (1024*1024):.2f} MB")
                        else:
                            # Check if we've been inactive too long
                            if time.time() - last_activity_time > inactive_threshold:
                                logger.warning(f"No data received for {inactive_threshold} seconds, connection may be stalled")
                                break
                
                # Verify download completed successfully
                final_size = file_path.stat().st_size
                logger.info(f"Download completed: {final_size / (1024*1024):.2f} MB")
                
                # Basic validation - file should be at least 1KB
                if final_size < 1000:
                    logger.warning(f"Downloaded file seems too small ({final_size} bytes)")
                    # Check if it's an error page
                    with open(file_path, 'r', encoding='latin1', errors='ignore') as f:
                        content = f.read()
                        if any(word in content.lower() for word in ['error', 'forbidden', 'not found', 'access denied']):
                            logger.error(f"Downloaded file appears to be an error page: {content[:500]}")
                            if attempt < max_attempts - 1:
                                continue
                            return False
                
                logger.info(f"Successfully downloaded {description}")
                return True
                
            except Exception as e:
                logger.error(f"Download failed for {description} (attempt {attempt + 1}): {str(e)}")
                if attempt < max_attempts - 1:
                    wait_time = random.uniform(10, 30)
                    logger.info(f"Waiting {wait_time:.1f}s before retry")
                    time.sleep(wait_time)
                    
        return False

    def _download_country_data(self) -> pd.DataFrame:
        """Download country data"""
        country_file = self.temp_dir / 'PAIS.csv'
        
        # Try curl first since Python requests are being blocked
        logger.info("Trying curl download method first")
        if self._try_alternative_download_method(self.country_url, country_file, "country data"):
            df = pd.read_csv(country_file, sep=';', encoding='latin1')
            logger.info(f"Downloaded country data with curl: {len(df)} records")
            return df

        # Only escalate to wget on 403/blocked (not transient connection resets).
        if getattr(self, '_last_curl_was_403', False):
            if self._try_wget_download(self.country_url, country_file, "country data"):
                df = pd.read_csv(country_file, sep=';', encoding='latin1')
                logger.info(f"Downloaded country data with wget: {len(df)} records")
                return df
        
        # Try streaming download with progress tracking as fallback
        if self._download_with_progress_tracking(self.country_url, country_file, "country data"):
            df = pd.read_csv(country_file, sep=';', encoding='latin1')
            logger.info(f"Downloaded country data with Python requests: {len(df)} records")
            return df
        
        # Last resort - try traditional HTTP requests with extreme patience
        for attempt in range(self.max_retries):
            try:
                logger.info(f"Last resort HTTP attempt {attempt + 1} for country data")
                
                # Wait much longer between attempts
                if attempt > 0:
                    wait_time = 60 * attempt  # 1 minute, 2 minutes, etc.
                    logger.info(f"Waiting {wait_time} seconds before attempt")
                    time.sleep(wait_time)
                
                # Get fresh session and simulate human behavior
                session = self._get_fresh_session()
                self._visit_main_site(session)
                time.sleep(random.uniform(10, 20))  # Longer delay
                
                # Try different approach - direct download without streaming
                headers = {
                    'Referer': 'https://balanca.mdic.gov.br/',
                    'Origin': 'https://balanca.mdic.gov.br',
                    'Accept': 'text/csv,*/*'
                }
                
                response = session.get(self.country_url, headers=headers, timeout=None)
                response.raise_for_status()
                
                # Save and read the file
                with open(country_file, 'w', encoding='utf-8') as f:
                    f.write(response.text)
                
                df = pd.read_csv(country_file, sep=';', encoding='latin1')
                logger.info(f"Downloaded country data with last resort method: {len(df)} records")
                return df
                
            except Exception as e:
                logger.warning(f"Last resort attempt {attempt + 1} failed for country data: {str(e)}")
                if attempt < self.max_retries - 1:
                    time.sleep(30)
        
        logger.error("All methods failed for country data download")
        raise Exception("Failed to download country data with all available methods")

    def _detect_and_standardize_csv_format(self, temp_file: Path, year: int) -> pd.DataFrame:
        """
        Detect CSV format and standardize it to handle all the different separators, 
        qualifiers, and column variations across years - robust scenario-based detection
        """
        logger.info(f"Detecting and standardizing CSV format for {temp_file} (year {year})")
        
        # Expected columns for trade data (standard order)
        expected_columns = ['CO_ANO', 'CO_MES', 'CO_NCM', 'CO_UNID', 'CO_PAIS', 
                           'SG_UF_NCM', 'CO_VIA', 'CO_URF', 'QT_ESTAT', 'KG_LIQUIDO', 'VL_FOB']
        
        # Read first few lines to detect format patterns. Iterate rather than
        # calling readlines(), which would pull the whole 100-175 MB file into a
        # list just to look at its head.
        lines = []
        with open(temp_file, 'r', encoding='latin1', errors='ignore') as f:
            for line in f:
                lines.append(line)
                if len(lines) >= 10:
                    break
        
        first_line = lines[0].strip() if lines else ""
        logger.info(f"First line: {first_line[:150]}...")
        
        df = None
        
        # Scenario 1: Malformed CSV with quoted semicolons (any year can have this)
        if '";' in first_line and '"' in first_line:
            logger.info("Detected malformed CSV with quoted semicolons")
            df = self._parse_malformed_csv(temp_file)
        
        # Scenario 2: Files with extra columns (VL_FRETE, VL_SEGURO, etc.)
        elif any(col in first_line for col in ['VL_FRETE', 'VL_SEGURO', 'VL_COFINS']):
            logger.info("Detected import format with extra columns")
            df = self._parse_import_with_extra_columns(temp_file)
        
        # Scenario 3: Standard CSV (try multiple approaches)
        else:
            logger.info("Attempting standard CSV parsing")
            df = self._parse_standard_csv_robust(temp_file)
        
        # If all parsing failed, try fallback methods
        if df is None or df.empty:
            logger.warning("All standard methods failed, trying fallback parsing")
            df = self._parse_fallback_csv(temp_file)
        
        if df is None or df.empty:
            raise Exception(f"Failed to parse {temp_file} with all methods")
        
        # Standardize column names and ensure we have the expected columns
        df = self._standardize_columns(df, expected_columns)
        
        # Ensure numeric columns are properly typed
        numeric_columns = ['CO_ANO', 'CO_MES', 'CO_NCM', 'CO_UNID', 'CO_PAIS', 
                          'CO_VIA', 'CO_URF', 'QT_ESTAT', 'KG_LIQUIDO', 'VL_FOB']
        for col in numeric_columns:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors='coerce')
        
        # Remove rows with invalid years (should be between 1997 and current year + 1)
        if 'CO_ANO' in df.columns:
            valid_years = (df['CO_ANO'] >= 1997) & (df['CO_ANO'] <= self.current_year + 1)
            df = df[valid_years]
        
        logger.info(f"Standardized CSV: {len(df)} records with columns: {list(df.columns)}")
        return df
    
    def _parse_malformed_csv(self, temp_file: Path) -> pd.DataFrame:
        """Parse malformed CSV format with semicolons in quotes (any year)"""
        try:
            with open(temp_file, 'r', encoding='latin1', errors='ignore') as f:
                lines = f.readlines()
            
            if not lines:
                return pd.DataFrame()
            
            # Parse header
            header_line = lines[0].strip()
            # Remove quotes and clean up separators
            header_clean = header_line.replace('"', '').replace(';""', ';').replace('""', '')
            
            # Try to extract headers
            if ';' in header_clean:
                headers = [h.strip() for h in header_clean.split(';') if h.strip()]
            else:
                # Fallback to standard headers
                headers = ['CO_ANO', 'CO_MES', 'CO_NCM', 'CO_UNID', 'CO_PAIS', 
                          'SG_UF_NCM', 'CO_VIA', 'CO_URF', 'QT_ESTAT', 'KG_LIQUIDO', 'VL_FOB']
            
            # Parse data lines
            data_rows = []
            for line_num, line in enumerate(lines[1:], 2):
                if not line.strip():
                    continue
                
                try:
                    # Clean the line - remove quotes and fix separators
                    clean_line = line.strip().replace('"', '').replace(';""', ';').replace('""', '')
                    if clean_line.endswith(';'):
                        clean_line = clean_line[:-1]
                    
                    # Split by semicolon
                    parts = clean_line.split(';')
                    
                    # Ensure we have the right number of columns
                    while len(parts) < len(headers):
                        parts.append('')
                    parts = parts[:len(headers)]
                    
                    data_rows.append(parts)
                except Exception as e:
                    if line_num <= 10:  # Only log first few errors
                        logger.warning(f"Error parsing line {line_num}: {str(e)}")
                    continue
            
            # Create DataFrame
            df = pd.DataFrame(data_rows, columns=headers)
            return df
            
        except Exception as e:
            logger.error(f"Failed to parse malformed CSV: {str(e)}")
            return pd.DataFrame()
    
    def _parse_import_with_extra_columns(self, temp_file: Path) -> pd.DataFrame:
        """Parse import files that have extra columns like VL_FRETE, VL_SEGURO"""
        # Read with pandas, then drop extra columns
        df = pd.read_csv(temp_file, encoding='latin1', sep=',', on_bad_lines='skip', low_memory=False)
        
        # Keep only the standard columns
        standard_columns = ['CO_ANO', 'CO_MES', 'CO_NCM', 'CO_UNID', 'CO_PAIS', 
                           'SG_UF_NCM', 'CO_VIA', 'CO_URF', 'QT_ESTAT', 'KG_LIQUIDO', 'VL_FOB']
        
        # Filter to only include columns that exist
        columns_to_keep = [col for col in standard_columns if col in df.columns]
        df = df[columns_to_keep]
        
        return df
    
    def _parse_standard_csv_robust(self, temp_file: Path) -> pd.DataFrame:
        """Parse standard CSV format with multiple fallback strategies"""
        # Try different combinations of separators, encodings, and options
        configs = [
            {'sep': ',', 'encoding': 'latin1', 'quotechar': '"'},
            {'sep': ';', 'encoding': 'latin1', 'quotechar': '"'},
            {'sep': ',', 'encoding': 'utf-8', 'quotechar': '"'},
            {'sep': ';', 'encoding': 'utf-8', 'quotechar': '"'},
            {'sep': ',', 'encoding': 'cp1252', 'quotechar': '"'},
            {'sep': ';', 'encoding': 'cp1252', 'quotechar': '"'},
            {'sep': ',', 'encoding': 'latin1', 'quotechar': "'"},
            {'sep': ';', 'encoding': 'latin1', 'quotechar': "'"},
        ]
        
        for config in configs:
            try:
                df = pd.read_csv(temp_file, on_bad_lines='skip', low_memory=False, **config)
                
                # Check if we got reasonable data
                expected_cols = ['CO_ANO', 'CO_MES', 'CO_NCM']
                if all(col in df.columns for col in expected_cols) and len(df) > 0:
                    logger.info(f"Successfully parsed with config: {config}")
                    return df
                    
            except Exception as e:
                continue
        
        # Try chunk-based reading as fallback
        logger.warning("Standard parsing failed, trying chunk-based approach")
        for config in configs:
            try:
                chunks = []
                chunk_size = 50000
                
                for chunk in pd.read_csv(temp_file, chunksize=chunk_size, 
                                       on_bad_lines='skip', low_memory=False, **config):
                    chunks.append(chunk)
                    if len(chunks) > 100:  # Prevent memory issues
                        break
                
                if chunks:
                    df = pd.concat(chunks, ignore_index=True)
                    expected_cols = ['CO_ANO', 'CO_MES', 'CO_NCM']
                    if all(col in df.columns for col in expected_cols) and len(df) > 0:
                        logger.info(f"Successfully parsed using chunks with config: {config}")
                        return df
                        
            except Exception as e:
                continue
        
        return None
    
    def _parse_fallback_csv(self, temp_file: Path) -> pd.DataFrame:
        """Last resort parsing methods for problematic files"""
        try:
            # Method 1: Read as text and parse manually
            logger.info("Trying manual text parsing")
            with open(temp_file, 'r', encoding='latin1', errors='ignore') as f:
                lines = f.readlines()
            
            if not lines:
                return pd.DataFrame()
            
            # Detect separator from first line
            first_line = lines[0].strip()
            if first_line.count(';') > first_line.count(','):
                sep = ';'
            else:
                sep = ','
            
            # Parse header
            headers = [h.strip().strip('"').strip("'") for h in first_line.split(sep)]
            
            # Parse data rows
            data_rows = []
            for line in lines[1:]:
                if not line.strip():
                    continue
                
                parts = line.strip().split(sep)
                # Clean parts
                parts = [p.strip().strip('"').strip("'") for p in parts]
                
                # Ensure correct number of columns
                while len(parts) < len(headers):
                    parts.append('')
                parts = parts[:len(headers)]
                
                data_rows.append(parts)
            
            df = pd.DataFrame(data_rows, columns=headers)
            
            # Validate we have expected columns
            expected_cols = ['CO_ANO', 'CO_MES', 'CO_NCM']
            if all(col in df.columns for col in expected_cols) and len(df) > 0:
                logger.info("Successfully parsed with manual text parsing")
                return df
                
        except Exception as e:
            logger.warning(f"Manual text parsing failed: {str(e)}")
        
        # Method 2: Try Python csv module
        try:
            import csv
            logger.info("Trying Python csv module")
            
            with open(temp_file, 'r', encoding='latin1', errors='ignore') as f:
                # Detect dialect
                sample = f.read(8192)
                f.seek(0)
                sniffer = csv.Sniffer()
                dialect = sniffer.sniff(sample, delimiters=',;')
                
                reader = csv.reader(f, dialect)
                rows = list(reader)
            
            if rows:
                headers = rows[0]
                data_rows = rows[1:]
                df = pd.DataFrame(data_rows, columns=headers)
                
                expected_cols = ['CO_ANO', 'CO_MES', 'CO_NCM']
                if all(col in df.columns for col in expected_cols) and len(df) > 0:
                    logger.info("Successfully parsed with Python csv module")
                    return df
                    
        except Exception as e:
            logger.warning(f"Python csv module parsing failed: {str(e)}")
        
        return pd.DataFrame()
    
    def _standardize_columns(self, df: pd.DataFrame, expected_columns: list) -> pd.DataFrame:
        """Standardize column names and ensure all expected columns exist"""
        # Clean column names (remove extra spaces, fix case)
        df.columns = df.columns.str.strip().str.upper()
        
        # Rename common variations
        column_mapping = {
            'ANO': 'CO_ANO',
            'MES': 'CO_MES', 
            'NCM': 'CO_NCM',
            'UNID': 'CO_UNID',
            'PAIS': 'CO_PAIS',
            'UF': 'SG_UF_NCM',
            'VIA': 'CO_VIA',
            'URF': 'CO_URF',
            'ESTAT': 'QT_ESTAT',
            'LIQUIDO': 'KG_LIQUIDO',
            'FOB': 'VL_FOB'
        }
        
        df.rename(columns=column_mapping, inplace=True)
        
        # Add missing columns with default values
        for col in expected_columns:
            if col not in df.columns:
                logger.warning(f"Missing column {col}, adding with default values")
                if col.startswith('CO_') or col.startswith('QT_') or col.startswith('KG_') or col.startswith('VL_'):
                    df[col] = 0
                else:
                    df[col] = ''
        
        # Reorder columns to match expected order
        df = df[expected_columns]
        
        return df

    def _read_csv_with_auto_separator(self, temp_file: Path, year: int) -> pd.DataFrame:
        """Read CSV file with automatic separator detection"""
        # Use the robust standardization method
        return self._detect_and_standardize_csv_format(temp_file, year)

    def _download_year_data(self, year: int, data_type: str) -> pd.DataFrame:
        """Download data for a specific year and type (EXP or IMP)"""
        url = f'{self.base_url}/{data_type}_{year}.csv'
        temp_file = self.temp_dir / f'{data_type}_{year}.csv'

        # Try curl first since Python requests are being blocked
        logger.info(f"Trying curl download method first for {data_type}_{year}")
        if self._try_alternative_download_method(url, temp_file, f"{data_type} data for {year}"):
            df = self._detect_and_standardize_csv_format(temp_file, year)
            logger.info(f"Downloaded {data_type} data for {year} with curl: {len(df)} records")
            return df

        # Only fall through to wget when curl reported 403/blocked.
        # For transient connection resets, skip wget (sunk cost) and rely on the
        # requests path's internal retry loop instead.
        if getattr(self, '_last_curl_was_403', False):
            if self._try_wget_download(url, temp_file, f"{data_type} data for {year}"):
                df = self._detect_and_standardize_csv_format(temp_file, year)
                logger.info(f"Downloaded {data_type} data for {year} with wget: {len(df)} records")
                return df

        # Try streaming download with progress tracking as fallback
        if self._download_with_progress_tracking(url, temp_file, f"{data_type} data for {year}"):
            df = self._detect_and_standardize_csv_format(temp_file, year)
            logger.info(f"Downloaded {data_type} data for {year} with Python requests: {len(df)} records")
            return df

        # If all methods failed
        logger.error(f"All methods failed for {data_type} data for year {year}")
        raise Exception(f"Failed to download {data_type}_{year} with all available methods")

    def _remote_file_timestamp(self, url: str):
        """Return the remote file's Last-Modified as a POSIX timestamp (or None).

        Comex publishes each year as one fixed URL that is rewritten only when a
        new month closes, so Last-Modified is an exact content version marker.
        A single HEAD is a few hundred milliseconds against a download that is
        100-175 MB at roughly 1 MB/s.
        """
        with self._remote_ts_lock:
            if url in self._remote_ts_cache:
                return self._remote_ts_cache[url]

        ts = None
        try:
            # curl, not requests: this host's chain does not validate against the
            # local trust store, so every requests call here dies on
            # CERTIFICATE_VERIFY_FAILED. The download path already relies on curl
            # for the same reason.
            import subprocess
            result = subprocess.run(
                [
                    'curl', '-sSI', '--max-time', '60', '--retry', '2', '--retry-delay', '2',
                    '-H', 'User-Agent: Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) '
                          'AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
                    '-H', 'Referer: https://balanca.mdic.gov.br/',
                    url,
                ],
                capture_output=True, text=True, timeout=90,
            )
            if result.returncode == 0:
                for line in result.stdout.splitlines():
                    if line.lower().startswith('last-modified:'):
                        ts = parsedate_to_datetime(line.split(':', 1)[1].strip()).timestamp()
                        break
            if ts is None:
                logger.warning(f"No Last-Modified for {url}; will download unconditionally")
        except Exception as e:
            logger.warning(f"HEAD failed for {url}: {e}")

        with self._remote_ts_lock:
            self._remote_ts_cache[url] = ts
        return ts

    def _temp_matches_remote(self, temp_file: Path, remote_ts) -> bool:
        """True when the cached temp file is stamped with this exact remote version.

        The stamp is the temp file's mtime, set to the remote Last-Modified only
        after the file has been fully downloaded, parsed and rewritten. Anything
        else (a partial download, a pandas rewrite, a manual copy) leaves a
        different mtime and forces a re-download, so the check fails safe.
        """
        if remote_ts is None or not temp_file.exists():
            return False
        return abs(temp_file.stat().st_mtime - remote_ts) <= 2

    def _stamp_temp_file(self, temp_file: Path, remote_ts) -> None:
        """Stamp a freshly saved temp file with the remote version it came from."""
        if remote_ts is None or not temp_file.exists():
            return
        try:
            os.utime(temp_file, (remote_ts, remote_ts))
        except Exception as e:
            logger.warning(f"Could not stamp {temp_file}: {e}")

    def _get_last_month_in_temp(self, year: int, data_type: str) -> int:
        """Read just the CO_MES column from a temp CSV and return the max month"""
        temp_file = self.temp_dir / f'{data_type}_{year}.csv'
        try:
            df = pd.read_csv(temp_file, usecols=['CO_MES'], nrows=None)
            return int(df['CO_MES'].max())
        except Exception:
            return 0

    def _should_download_year(self, year: int, data_type: str) -> bool:
        """Check if we should download data for a specific year"""
        temp_file = self.temp_dir / f'{data_type}_{year}.csv'

        if not temp_file.exists():
            return True

        # Check if file is too small (might be corrupted or incomplete)
        if temp_file.stat().st_size < 10000:
            logger.warning(f"File {temp_file} seems too small ({temp_file.stat().st_size} bytes), will re-download")
            return True

        # Current year and previous year carry late-arriving/revised rows, so they
        # can never be trusted on age alone. They can be trusted on *version*:
        # ask the server what its Last-Modified is and only re-download when it
        # differs from the version the cached file was stamped with. Comex
        # rewrites these files once a month, so on most days this skips ~290 MB
        # of identical bytes at roughly 1 MB/s.
        if year >= self.current_year - 1:
            url = f'{self.base_url}/{data_type}_{year}.csv'
            remote_ts = self._remote_file_timestamp(url)
            if self._temp_matches_remote(temp_file, remote_ts):
                logger.info(
                    f"{data_type}_{year} unchanged upstream "
                    f"(Last-Modified {datetime.fromtimestamp(remote_ts):%Y-%m-%d %H:%M}), skipping download"
                )
                return False
            return True

        # Historical years (< current_year - 1): Comex never revises closed years.
        # If the cached file has December, reuse it without re-downloading.
        last_month = self._get_last_month_in_temp(year, data_type)
        if last_month < 12:
            logger.info(f"{data_type}_{year} only has data through month {last_month}, will re-download")
            return True

        logger.info(f"{data_type}_{year} cached and complete, skipping download")
        return False

    def _download_and_save_temp(self) -> None:
        """Download trade data and save to temp folder. Populates self.downloaded_years."""
        self.downloaded_years = set()

        country_df = self._download_country_data()
        country_file = self.temp_dir / 'PAIS.csv'
        country_df.to_csv(country_file, index=False, encoding='utf-8')
        logger.info(f"Saved country data to {country_file}")

        # Determine which years to download, partitioned by mode so we can run
        # exports and imports in separate pools (keeps error recovery / rate
        # limiting per-mode and avoids cross-mode confusion).
        exp_years = [y for y in range(self.start_year, self.current_year + 1)
                     if self._should_download_year(y, 'EXP')]
        imp_years = [y for y in range(self.start_year, self.current_year + 1)
                     if self._should_download_year(y, 'IMP')]

        if not exp_years and not imp_years:
            logger.info("No new data to download")
            return

        total_to_download = len(exp_years) + len(imp_years)
        logger.info(f"Will download {total_to_download} files ({len(exp_years)} EXP + {len(imp_years)} IMP)")

        def download_and_save(year_type):
            year, data_type = year_type
            try:
                # Each worker creates its own session with randomized headers/UA
                # so parallel connections look distinct to anti-bot heuristics.
                create_session(randomize=True).close()
                time.sleep(random.uniform(0.5, 2.0))
                # Read the remote version marker *before* fetching, so a file that
                # changed mid-download is stamped with the older version and gets
                # re-fetched next run rather than being wrongly considered current.
                remote_ts = self._remote_file_timestamp(f'{self.base_url}/{data_type}_{year}.csv')
                df = self._download_year_data(year, data_type)
                temp_file = self.temp_dir / f'{data_type}_{year}.csv'
                df.to_csv(temp_file, index=False, encoding='utf-8')
                self._stamp_temp_file(temp_file, remote_ts)
                logger.info(f"Saved {data_type}_{year} to temp folder")
                return True, (year, data_type)
            except Exception as e:
                logger.error(f"Failed to download {data_type}_{year}: {str(e)}")
                return False, (year, data_type)

        # Run EXP and IMP in separate pools (one mode at a time).
        results = []
        for mode, years in [('EXP', exp_years), ('IMP', imp_years)]:
            if not years:
                continue
            logger.info(f"Starting parallel download pool for {mode} ({len(years)} years, max_workers=4)")
            tasks = [(y, mode) for y in years]
            with concurrent.futures.ThreadPoolExecutor(max_workers=4) as executor:
                results.extend(list(executor.map(download_and_save, tasks)))

        successful_downloads = sum(result[0] for result in results)
        failed_downloads = [result[1] for result in results if not result[0]]

        # Track successfully downloaded years
        for success, (year, data_type) in results:
            if success:
                self.downloaded_years.add((year, data_type))

        logger.info(f"Successfully downloaded {successful_downloads}/{total_to_download} files")

        # Retry failed downloads sequentially
        if failed_downloads:
            logger.info(f"Retrying {len(failed_downloads)} failed downloads sequentially...")
            for year, data_type in failed_downloads:
                try:
                    logger.info(f"Retrying {data_type}_{year}...")
                    remote_ts = self._remote_file_timestamp(f'{self.base_url}/{data_type}_{year}.csv')
                    df = self._download_year_data(year, data_type)
                    temp_file = self.temp_dir / f'{data_type}_{year}.csv'
                    df.to_csv(temp_file, index=False, encoding='utf-8')
                    self._stamp_temp_file(temp_file, remote_ts)
                    logger.info(f"Successfully retried and saved {data_type}_{year}")
                    successful_downloads += 1
                    self.downloaded_years.add((year, data_type))
                except Exception as e:
                    logger.error(f"Retry also failed for {data_type}_{year}: {str(e)}")

        logger.info(f"Final result: {successful_downloads}/{total_to_download} files downloaded")

        if successful_downloads == 0 and total_to_download > 0:
            logger.warning("No new files were downloaded, but will continue with existing data")

    def _load_temp_files(self, years_filter=None) -> tuple:
        """Load temp files and return separate export and import dataframes.

        Args:
            years_filter: Optional set of years to load. If None, loads all years.
        """
        # Match EXP_<year>.csv / IMP_<year>.csv only. A plain 'EXP_*.csv' glob also
        # picks up the EXP_<year>_MUN.csv files another extractor keeps in temp/,
        # which carry a different schema (SH4/CO_MUN, no CO_NCM) and are parsed and
        # thrown away again by the NCM merge.
        export_files = list(self.temp_dir.glob('EXP_[0-9][0-9][0-9][0-9].csv'))
        import_files = list(self.temp_dir.glob('IMP_[0-9][0-9][0-9][0-9].csv'))

        if years_filter:
            export_files = [f for f in export_files
                           if int(f.name.split('_')[1].split('.')[0]) in years_filter]
            import_files = [f for f in import_files
                           if int(f.name.split('_')[1].split('.')[0]) in years_filter]
        
        logger.info(f"Found {len(export_files)} export files and {len(import_files)} import files")
        
        # Load export files with robust CSV parsing
        export_dfs = []
        successful_exports = 0
        for file in sorted(export_files):
            try:
                logger.info(f"Loading export file: {file}")
                # Extract year from filename
                year = int(file.name.split('_')[1].split('.')[0])
                
                # Use the robust CSV reader
                df = self._detect_and_standardize_csv_format(file, year)
                if df is not None and len(df) > 0:
                    # Validate year data makes sense
                    if 'CO_ANO' in df.columns:
                        valid_years = df['CO_ANO'].notna() & (df['CO_ANO'] >= 1997) & (df['CO_ANO'] <= self.current_year + 1)
                        df = df[valid_years]
                    
                    if len(df) > 0:
                        export_dfs.append(df)
                        successful_exports += 1
                        logger.info(f"Successfully loaded {len(df)} records from {file} (year {year})")
                    else:
                        logger.warning(f"File {file} has no valid data after filtering")
                else:
                    logger.warning(f"File {file} could not be parsed or is empty")
            except Exception as e:
                logger.error(f"Failed to load {file}: {str(e)}")
                # Continue processing other files even if one fails
                continue
        
        # Load import files with robust CSV parsing
        import_dfs = []
        successful_imports = 0
        for file in sorted(import_files):
            try:
                logger.info(f"Loading import file: {file}")
                # Extract year from filename
                year = int(file.name.split('_')[1].split('.')[0])
                
                # Use the robust CSV reader
                df = self._detect_and_standardize_csv_format(file, year)
                if df is not None and len(df) > 0:
                    # Validate year data makes sense
                    if 'CO_ANO' in df.columns:
                        valid_years = df['CO_ANO'].notna() & (df['CO_ANO'] >= 1997) & (df['CO_ANO'] <= self.current_year + 1)
                        df = df[valid_years]
                    
                    if len(df) > 0:
                        import_dfs.append(df)
                        successful_imports += 1
                        logger.info(f"Successfully loaded {len(df)} records from {file} (year {year})")
                    else:
                        logger.warning(f"File {file} has no valid data after filtering")
                else:
                    logger.warning(f"File {file} could not be parsed or is empty")
            except Exception as e:
                logger.error(f"Failed to load {file}: {str(e)}")
                # Continue processing other files even if one fails
                continue
        
        # Combine all files
        exports_df = pd.concat(export_dfs, ignore_index=True) if export_dfs else pd.DataFrame()
        imports_df = pd.concat(import_dfs, ignore_index=True) if import_dfs else pd.DataFrame()
        
        # Load country data
        country_file = self.temp_dir / 'PAIS.csv'
        country_df = pd.read_csv(country_file, encoding='utf-8')
        
        logger.info(f"Successfully loaded {successful_exports}/{len(export_files)} export files")
        logger.info(f"Successfully loaded {successful_imports}/{len(import_files)} import files")
        logger.info(f"Total exports: {len(exports_df)} records")
        logger.info(f"Total imports: {len(imports_df)} records")
        logger.info(f"Loaded countries: {len(country_df)} records")
        
        # Log year ranges if data exists
        if not exports_df.empty and 'CO_ANO' in exports_df.columns:
            min_year = exports_df['CO_ANO'].min()
            max_year = exports_df['CO_ANO'].max()
            logger.info(f"Export data year range: {min_year} - {max_year}")
        
        if not imports_df.empty and 'CO_ANO' in imports_df.columns:
            min_year = imports_df['CO_ANO'].min()
            max_year = imports_df['CO_ANO'].max()
            logger.info(f"Import data year range: {min_year} - {max_year}")
        
        return exports_df, imports_df, country_df

    def _merge_and_filter_data(self, df: pd.DataFrame, country_df: pd.DataFrame) -> pd.DataFrame:
        """Merge and filter data with grouping files"""
        logger.info(f"Starting merge and filter process for {len(df)} records")
        
        # Inner merge with NCM grouping (this filters the data)
        df_filtered = df.merge(self.ncm_grouping, on='CO_NCM', how='inner')
        logger.info(f"After NCM merge: {len(df_filtered)} records ({len(df_filtered)/len(df)*100:.2f}% retained)")
        
        # Merge with country data to get country names
        df_final = df_filtered.merge(
            country_df[['CO_PAIS', 'NO_PAIS_ING']], 
            on='CO_PAIS', 
            how='left'
        )
        df_final.rename(columns={'NO_PAIS_ING': 'NO_PAIS'}, inplace=True)
        
        logger.info(f"After country merge: {len(df_final)} records")
        
        return df_final

    def _add_date_column(self, df: pd.DataFrame) -> pd.DataFrame:
        """Add date column using year and month"""
        # Convert to int first to handle float values, then to string
        df['CO_ANO'] = df['CO_ANO'].astype(float).astype(int)
        df['CO_MES'] = df['CO_MES'].astype(float).astype(int)
        
        df['Date'] = pd.to_datetime(
            df['CO_ANO'].astype(str) + '-' + 
            df['CO_MES'].astype(str).str.zfill(2) + '-01'
        )
        return df

    def _group_and_aggregate(self, df: pd.DataFrame) -> pd.DataFrame:
        """Group and sum data by required dimensions"""
        logger.info(f"Starting aggregation for {len(df)} records")
        
        # Add date column
        df = self._add_date_column(df)
        
        # Define grouping columns
        group_cols = ['CO_ANO', 'CO_MES', 'Date', 'SG_UF_NCM', 'NO_PAIS', 'PRODUCT', 'SHEET']
        
        # Define aggregation columns
        agg_cols = {
            'QT_ESTAT': 'sum',
            'KG_LIQUIDO': 'sum',
            'VL_FOB': 'sum'
        }
        
        # Group and aggregate
        df_grouped = df.groupby(group_cols).agg(agg_cols).reset_index()
        
        # Rename columns to match requirements
        df_grouped.rename(columns={
            'CO_ANO': 'Year',
            'CO_MES': 'Month'
        }, inplace=True)
        
        logger.info(f"After aggregation: {len(df_grouped)} records")
        
        return df_grouped

    def _save_by_sheet_category(self, df: pd.DataFrame, data_type: str, years_updated=None) -> None:
        """Break down and save files by SHEET category.

        Args:
            df: Processed DataFrame to save.
            data_type: 'exports' or 'imports'.
            years_updated: Optional set of years that were reprocessed. When provided,
                existing output CSVs are read and rows for these years are replaced
                with the new data (incremental merge). When None, the full DataFrame
                is written as-is (cold / full run).
        """
        logger.info(f"Saving {data_type} files by SHEET category")

        unique_sheets = df['SHEET'].unique()
        logger.info(f"Found {len(unique_sheets)} unique SHEET categories: {list(unique_sheets)}")

        datasets_dir = self.datasets_dir

        for sheet in unique_sheets:
            sheet_df = df[df['SHEET'] == sheet].copy()

            # Create filename based on naming convention
            filename = f"BR_{data_type.upper()}_{sheet.upper()}.csv"
            filepath = datasets_dir / filename

            # Normalize Date column to string format (YYYY-MM-DD) for consistent output
            if 'Date' in sheet_df.columns:
                sheet_df['Date'] = pd.to_datetime(sheet_df['Date']).dt.strftime('%Y-%m-%d')

            # Incremental merge: keep existing rows for years we didn't reprocess
            if years_updated and filepath.exists():
                try:
                    existing = pd.read_csv(filepath)
                    existing = existing[~existing['Year'].isin(years_updated)]
                    sheet_df = pd.concat([existing, sheet_df], ignore_index=True)
                    logger.info(f"Incremental merge for {filename}: kept existing + replaced years {years_updated}")
                except Exception as e:
                    logger.warning(f"Could not read existing {filename} for incremental merge, overwriting: {e}")

            # Give equal-date rows a complete order so unchanged refreshes keep
            # identical bytes and can share snapshot storage.
            sort_columns = ['Date'] + [column for column in sheet_df.columns if column != 'Date']
            sheet_df = sheet_df.sort_values(
                sort_columns, kind='mergesort', na_position='last', ignore_index=True,
            )

            # Save using the standard save_dataset function
            save_dataset(sheet_df, filename)

            logger.info(f"Saved {filename} with {len(sheet_df)} records")

            # Offline compatibility: two sibling series per sheet (USD FOB + KG NET)
            run_id = getattr(self, "_offline_run_id", None)
            if run_id is not None:
                self._prepare_compatibility_sheet(sheet_df, data_type, sheet)

    def _prepare_compatibility_sheet(self, sheet_df: pd.DataFrame, data_type: str, sheet: str) -> None:
        """Compatibility conversion a sheet's aggregated data to Offline as two sibling series.

        One series for VL_FOB (USD) and one for KG_LIQUIDO (net weight). Each
        row is a (Date, UF, Country, Product) tuple encoded in dims.
        """
        if sheet_df is None or sheet_df.empty:
            return
        if not hasattr(self, "_offline_run_id") or self._offline_run_id is None:
            return

        base = sheet_df.copy()
        base["date"] = pd.to_datetime(base["Date"]).dt.date
        base["dims"] = base.apply(
            lambda r: {
                "uf": str(r.get("SG_UF_NCM") or ""),
                "country": str(r.get("NO_PAIS") or ""),
                "product": str(r.get("PRODUCT") or ""),
            },
            axis=1,
        )
        sheet_tag = str(sheet).replace(" ", "_").upper()
        for value_col, metric in [("VL_FOB", "FOB_USD"), ("KG_LIQUIDO", "KG_NET")]:
            if value_col not in base.columns:
                continue
            long = base.copy()
            long["value"] = pd.to_numeric(long[value_col], errors="coerce")
            long = long.dropna(subset=["value"])[["date", "value", "dims"]]
            if long.empty:
                continue
            series_id = f"BR_{data_type}_{sheet_tag}_{metric}".upper()
            try:
                result = record_series(long, series_id=series_id, run_id=self._offline_run_id, record_event=False)
                self._offline_stats["rows_written"] += result.rows_written
                self._offline_stats["rows_added"]   += result.rows_added
                self._offline_stats["rows_revised"] += result.rows_revised
                logger.info(
                    f"Offline {series_id}: wrote {result.rows_written}, "
                    f"added {result.rows_added}, revised {result.rows_revised}"
                )
            except Exception as e:
                logger.error(f"Offline compatibility hook failed for {series_id}: {e}")

    def reprocess_existing_exports(self) -> None:
        """Reprocess all existing EXP files with CO_NCM grouping"""
        start_time = time.time()
        
        logger.info("Starting reprocessing of existing EXP files with CO_NCM grouping")
        
        try:
            # Load only export files and country data
            export_files = list(self.temp_dir.glob('EXP_[0-9][0-9][0-9][0-9].csv'))
            country_file = self.temp_dir / 'PAIS.csv'
            
            if not export_files:
                logger.warning("No EXP files found in temp directory")
                return
                
            if not country_file.exists():
                logger.error("Country file (PAIS.csv) not found in temp directory")
                raise Exception("Country file is required for processing")
            
            logger.info(f"Found {len(export_files)} export files to reprocess")
            
            # Load country data
            country_df = pd.read_csv(country_file, encoding='utf-8')
            logger.info(f"Loaded country data: {len(country_df)} records")
            
            # Load and process export files
            export_dfs = []
            successful_exports = 0
            
            for file in sorted(export_files):
                try:
                    logger.info(f"Loading export file: {file}")
                    # Extract year from filename
                    year = int(file.name.split('_')[1].split('.')[0])
                    
                    # Use the robust CSV reader
                    df = self._detect_and_standardize_csv_format(file, year)
                    if df is not None and len(df) > 0:
                        # Validate year data makes sense
                        if 'CO_ANO' in df.columns:
                            valid_years = df['CO_ANO'].notna() & (df['CO_ANO'] >= 1997) & (df['CO_ANO'] <= self.current_year + 1)
                            df = df[valid_years]
                        
                        if len(df) > 0:
                            export_dfs.append(df)
                            successful_exports += 1
                            logger.info(f"Successfully loaded {len(df)} records from {file} (year {year})")
                        else:
                            logger.warning(f"File {file} has no valid data after filtering")
                    else:
                        logger.warning(f"File {file} could not be parsed or is empty")
                except Exception as e:
                    logger.error(f"Failed to load {file}: {str(e)}")
                    continue
            
            if not export_dfs:
                logger.error("No valid export data could be loaded")
                return
            
            # Combine all export files
            logger.info("Combining all export files...")
            exports_df = pd.concat(export_dfs, ignore_index=True)
            logger.info(f"Total combined exports: {len(exports_df)} records")
            
            # Process in manageable chunks
            chunk_size = 1000000
            export_chunks = [exports_df[i:i+chunk_size] for i in range(0, len(exports_df), chunk_size)]
            
            processed_export_chunks = []
            for i, chunk in enumerate(export_chunks):
                logger.info(f"Processing export chunk {i+1}/{len(export_chunks)} ({len(chunk)} records)")
                chunk_start = time.time()
                
                # Merge and filter with CO_NCM grouping
                chunk_filtered = self._merge_and_filter_data(chunk, country_df)
                if not chunk_filtered.empty:
                    # Add date column
                    chunk_filtered = self._add_date_column(chunk_filtered)
                    # Group and aggregate
                    chunk_aggregated = self._group_and_aggregate(chunk_filtered)
                    processed_export_chunks.append(chunk_aggregated)
                    
                chunk_time = time.time() - chunk_start
                logger.info(f"Export chunk {i+1} processed in {chunk_time:.1f} seconds")
                
                # Force garbage collection to free memory
                del chunk_filtered
                gc.collect()
            
            if processed_export_chunks:
                # Combine all processed chunks
                logger.info("Combining processed export chunks...")
                exports_final = pd.concat(processed_export_chunks, ignore_index=True)
                
                # Save exports data by sheet category
                logger.info("Saving reprocessed export data...")
                self._save_by_sheet_category(exports_final, 'exports')
                
                logger.info(f"Successfully reprocessed and saved {len(exports_final)} aggregated export records")
                del exports_final, processed_export_chunks
                gc.collect()
            else:
                logger.warning("No export data remained after filtering with CO_NCM grouping")
            
            total_time = time.time() - start_time
            logger.info(f"Reprocessing of existing EXP files completed successfully in {total_time:.1f} seconds")
            
        except Exception as e:
            total_time = time.time() - start_time
            logger.error(f"Error in reprocessing after {total_time:.1f} seconds: {str(e)}")
            raise
        finally:
            # Final garbage collection
            gc.collect()

    def extract(self) -> None:
        """Main method to extract, process and save trade data"""
        start_time = time.time()

        logger.info("Starting Brazilian Trade Data extraction")

        try:
            # Step 1: Download and save temp files (skip if requested)
            if self.skip_download:
                logger.info("Step 1: Skipping download (using existing files)...")
                self.downloaded_years = set()
            else:
                logger.info("Step 1: Downloading data...")
                step_start = time.time()
                self._download_and_save_temp()
                step_time = time.time() - step_start
                logger.info(f"Download step completed in {step_time:.1f} seconds")

            # Determine which years to reprocess
            years_to_process = {year for year, _ in self.downloaded_years} if hasattr(self, 'downloaded_years') and self.downloaded_years else None

            if years_to_process:
                logger.info(f"Incremental mode: will process only years {sorted(years_to_process)}")
            elif not self.skip_download and hasattr(self, 'downloaded_years') and not self.downloaded_years:
                # Every year was already current upstream, so no bytes were fetched.
                # Still rebuild the recent years from the cached temp files: the
                # output CSVs get rewritten (identical content, fresh mtime) so the
                # daily run always leaves the datasets it owns on disk instead of
                # silently producing nothing. This is cheap — the download is what
                # costs minutes, not the parse.
                years_to_process = {self.current_year - 1, self.current_year}
                logger.info(
                    f"Nothing changed upstream; rebuilding years {sorted(years_to_process)} "
                    f"from the cached temp files"
                )
            else:
                logger.info("Full mode: will process all years")

            # Step 2: Load temp files (only changed years in incremental mode)
            logger.info("Step 2: Loading temporary files...")
            step_start = time.time()
            exports_df, imports_df, country_df = self._load_temp_files(years_filter=years_to_process)
            step_time = time.time() - step_start
            logger.info(f"Loading step completed in {step_time:.1f} seconds")

            # Step 3: Process exports
            if not exports_df.empty:
                logger.info("Step 3a: Processing exports data...")
                step_start = time.time()

                # Process in manageable chunks to avoid memory issues
                chunk_size = 1000000
                export_chunks = [exports_df[i:i+chunk_size] for i in range(0, len(exports_df), chunk_size)]

                processed_export_chunks = []
                for i, chunk in enumerate(export_chunks):
                    logger.info(f"Processing export chunk {i+1}/{len(export_chunks)} ({len(chunk)} records)")
                    chunk_start = time.time()

                    # Merge and filter
                    chunk_filtered = self._merge_and_filter_data(chunk, country_df)
                    if not chunk_filtered.empty:
                        # Add date column
                        chunk_filtered = self._add_date_column(chunk_filtered)
                        # Group and aggregate
                        chunk_aggregated = self._group_and_aggregate(chunk_filtered)
                        processed_export_chunks.append(chunk_aggregated)

                    chunk_time = time.time() - chunk_start
                    logger.info(f"Export chunk {i+1} processed in {chunk_time:.1f} seconds")

                    # Force garbage collection to free memory
                    del chunk_filtered
                    gc.collect()

                if processed_export_chunks:
                    # Combine all processed chunks
                    logger.info("Combining export chunks...")
                    exports_final = pd.concat(processed_export_chunks, ignore_index=True)
                    # Re-aggregate to merge groups that spanned chunk boundaries
                    if len(processed_export_chunks) > 1:
                        group_cols = ['Year', 'Month', 'Date', 'SG_UF_NCM', 'NO_PAIS', 'PRODUCT', 'SHEET']
                        agg_cols = {c: 'sum' for c in ['QT_ESTAT', 'KG_LIQUIDO', 'VL_FOB'] if c in exports_final.columns}
                        exports_final = exports_final.groupby(group_cols).agg(agg_cols).reset_index()
                        logger.info(f"Re-aggregated exports: {len(exports_final)} records")
                    # Save exports data (incremental merge when years_to_process is set)
                    self._save_by_sheet_category(exports_final, 'exports', years_updated=years_to_process)
                    del exports_final, processed_export_chunks
                    gc.collect()

                step_time = time.time() - step_start
                logger.info(f"Exports processing completed in {step_time:.1f} seconds")
            else:
                logger.warning("No export data to process")

            # Step 4: Process imports
            if not imports_df.empty:
                logger.info("Step 4: Processing imports data...")
                step_start = time.time()

                # Process in manageable chunks
                import_chunks = [imports_df[i:i+chunk_size] for i in range(0, len(imports_df), chunk_size)]

                processed_import_chunks = []
                for i, chunk in enumerate(import_chunks):
                    logger.info(f"Processing import chunk {i+1}/{len(import_chunks)} ({len(chunk)} records)")
                    chunk_start = time.time()

                    # Merge and filter
                    chunk_filtered = self._merge_and_filter_data(chunk, country_df)
                    if not chunk_filtered.empty:
                        # Add date column
                        chunk_filtered = self._add_date_column(chunk_filtered)
                        # Group and aggregate
                        chunk_aggregated = self._group_and_aggregate(chunk_filtered)
                        processed_import_chunks.append(chunk_aggregated)

                    chunk_time = time.time() - chunk_start
                    logger.info(f"Import chunk {i+1} processed in {chunk_time:.1f} seconds")

                    # Force garbage collection to free memory
                    del chunk_filtered
                    gc.collect()

                if processed_import_chunks:
                    # Combine all processed chunks
                    logger.info("Combining import chunks...")
                    imports_final = pd.concat(processed_import_chunks, ignore_index=True)
                    # Re-aggregate to merge groups that spanned chunk boundaries
                    if len(processed_import_chunks) > 1:
                        group_cols = ['Year', 'Month', 'Date', 'SG_UF_NCM', 'NO_PAIS', 'PRODUCT', 'SHEET']
                        agg_cols = {c: 'sum' for c in ['QT_ESTAT', 'KG_LIQUIDO', 'VL_FOB'] if c in imports_final.columns}
                        imports_final = imports_final.groupby(group_cols).agg(agg_cols).reset_index()
                        logger.info(f"Re-aggregated imports: {len(imports_final)} records")
                    # Save imports data (incremental merge when years_to_process is set)
                    self._save_by_sheet_category(imports_final, 'imports', years_updated=years_to_process)
                    del imports_final, processed_import_chunks
                    gc.collect()

                step_time = time.time() - step_start
                logger.info(f"Imports processing completed in {step_time:.1f} seconds")
            else:
                logger.warning("No import data to process")

            total_time = time.time() - start_time
            logger.info(f"Brazilian Trade Data extraction completed successfully in {total_time:.1f} seconds")

        except Exception as e:
            total_time = time.time() - start_time
            logger.error(f"Error in extraction after {total_time:.1f} seconds: {str(e)}")
            raise
        finally:
            # Clean up session if it exists
            if hasattr(self, 'session') and self.session:
                self.session.close()

            # Final garbage collection
            gc.collect()

def run(skip_download=False):
    """Run the Brazilian Trade extractor

    Args:
        skip_download (bool): If True, skip downloading files and use existing temp files
    """
    with track_run("br_trade_exports_imports") as stats:
        try:
            extractor = BrazilTradeExtractor(skip_download=skip_download)
            extractor._offline_run_id = stats["run_id"]
            extractor._offline_stats = stats
            extractor.extract()
            return True
        except Exception as e:
            logger.error(f"Failed to run Brazilian Trade extractor: {str(e)}")
            return False

def reprocess_exports():
    """Reprocess all existing EXP files with CO_NCM grouping - one-time operation"""
    try:
        extractor = BrazilTradeExtractor(skip_download=True)
        extractor.reprocess_existing_exports()
        return True
    except Exception as e:
        logger.error(f"Failed to reprocess existing exports: {str(e)}")
        return False

if __name__ == "__main__":
    # By default run the normal extraction
    # Usage:
    # - python br_trade_exports_imports.py              -> normal extraction with download
    # - python br_trade_exports_imports.py --skip-download -> process without downloading
    # - python br_trade_exports_imports.py reprocess     -> reprocess existing EXP files
    import sys
    
    if len(sys.argv) > 1:
        if sys.argv[1] == 'reprocess':
            print("Running reprocessing of existing EXP files...")
            success = reprocess_exports()
            if success:
                print("Reprocessing completed successfully!")
            else:
                print("Reprocessing failed!")
                sys.exit(1)
        elif sys.argv[1] in ['--skip-download', '--no-download', '-s']:
            print("Running extraction without downloading (using existing files)...")
            success = run(skip_download=True)
            if success:
                print("Extraction completed successfully!")
            else:
                print("Extraction failed!")
                sys.exit(1)
        else:
            print(f"Unknown argument: {sys.argv[1]}")
            print("Usage:")
            print("  python br_trade_exports_imports.py              -> normal extraction with download")
            print("  python br_trade_exports_imports.py --skip-download -> process without downloading")
            print("  python br_trade_exports_imports.py reprocess     -> reprocess existing EXP files")
            sys.exit(1)
    else:
        run()
