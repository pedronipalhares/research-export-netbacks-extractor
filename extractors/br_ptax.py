"""Fetch the Brazilian central bank's daily PTAX selling rate, SGS series 1."""
from datetime import date, timedelta
import os

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from import_utils import save_dataset

URL = "https://api.bcb.gov.br/dados/serie/bcdata.sgs.1/dados"


def parse(records):
    frame = pd.DataFrame(records)
    if frame.empty or not {"data", "valor"} <= set(frame):
        raise ValueError("Expected observations from SGS series 1")
    result = pd.DataFrame({
        "DATE": pd.to_datetime(frame["data"], format="%d/%m/%Y"),
        "GLOBAL_CURNCY_BRL": pd.to_numeric(frame["valor"], errors="raise"),
    })
    if result.isna().any().any() or (result.GLOBAL_CURNCY_BRL <= 0).any():
        raise ValueError("Missing or nonpositive PTAX rate")
    return result


def run():
    start = date(int(os.getenv("TRADE_START_YEAR", "1997")), 1, 1)
    frames = []
    with requests.Session() as session:
        session.mount("https://", HTTPAdapter(max_retries=Retry(
            total=3, backoff_factor=1, status_forcelist=(429, 500, 502, 503, 504))))
        while start <= date.today():
            end = min(date(start.year + 7, 12, 31), date.today())
            response = session.get(URL, params={"formato": "json",
                                   "dataInicial": start.strftime("%d/%m/%Y"),
                                   "dataFinal": end.strftime("%d/%m/%Y")}, timeout=(10, 60))
            response.raise_for_status()
            frames.append(parse(response.json()))
            start = end + timedelta(days=1)
    rates = pd.concat(frames, ignore_index=True).sort_values("DATE")
    if rates.DATE.duplicated().any():
        raise ValueError("Duplicate PTAX dates")
    save_dataset(rates, "GLOBAL_CURNCY_BRL.csv")


if __name__ == "__main__":
    run()
