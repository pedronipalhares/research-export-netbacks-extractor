# Research · Export netbacks

Estimate grain export value after inland freight. Align customs weights, monthly exchange rates and routes to the relevant port.

**Trade and logistics** · Python 3.11 · [Portfolio index](https://github.com/pedronipalhares/br-slaughter-ibge-extractor/tree/portfolio)

> **Download verified** · The live run produced 34 local file(s) and passed the runner’s output checks. This confirms retrieval at test time. It does not establish that every historical period is complete.

## Data and method

**Source** — `api.bcb.gov.br`, `balanca.mdic.gov.br`, `portaldeinformacoes.conab.gov.br`

The runner executes the following stages in order. Each stage reads the files created by its prerequisites.

1. [br_ptax](extractors/br_ptax.py) → `GLOBAL_CURNCY_BRL.csv`.
2. [br_trade_exports_imports](extractors/br_trade_exports_imports.py) → `BR_EXPORTS_BEEF.csv`, `BR_EXPORTS_BEVERAGES.csv`, `BR_EXPORTS_CHICKEN.csv` and additional files.
3. [br_freight_prices](extractors/br_freight_prices.py) → `BR_FREIGHT_PRICES.csv`.
4. [research_indicators](extractors/research_indicators.py) → `RESEARCH_EXPORT_NETBACKS.csv`, `RESEARCH_EXPORT_NETBACKS.csv.lineage.json`.

Included reference files are [CO_NCM.xlsx](groupings/CO_NCM.xlsx), [PAIS.csv](groupings/PAIS.csv), [indicator_recipes.json](config/indicator_recipes.json). Review these mappings and assumptions when updating the methodology.

## Installation

Use an isolated environment. The commands below use macOS or Linux.

```sh
git clone https://github.com/pedronipalhares/research-export-netbacks-extractor.git
cd research-export-netbacks-extractor
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
```

## Access and configuration

The code does not require an API key. Access remains subject to the source provider’s terms and availability.

The runner fetches the Banco Central do Brasil PTAX selling rate (SGS series 1) in BRL per USD, then customs values and freight rates. The conversion uses the monthly mean of daily PTAX readings. This public rate may differ from a company’s realized conversion rate.

The default backfill starts in 1997. Set `TRADE_START_YEAR` to a later year to limit the download. Leave enough space for compressed archives and their expanded data.

## Run and verify

```sh
python -m unittest -v
python run.py --check
python run.py
```

The tests load the source modules with outbound connections disabled and check local file writes, empty results, path containment and log redaction. The second command prints the [execution plan](source.json) without downloading data. The final command runs the pipeline.

## Outputs

Look under `datasets/`. The runner checks for populated files and reports how many were written during this run. A prior file can remain available when the source has no update. Check observation dates before using it.

| File or pattern | Fields and units |
| --- | --- |
| `RESEARCH_EXPORT_NETBACKS.csv` | Source-dependent fields. Inspect the output header. |
| `RESEARCH_EXPORT_NETBACKS.csv.lineage.json` | Source-dependent fields. Inspect the output header. |

## Inspect a result

Run this from the repository root after a successful refresh.

```python
from pathlib import Path

import pandas as pd

files = sorted(Path("datasets").glob("RESEARCH_EXPORT_NETBACKS.csv"))
if not files:
    raise FileNotFoundError("Check the download summary and available products.")
frame = pd.read_csv(files[0], low_memory=False)
print(files[0].name, frame.shape)
print(frame.columns.tolist())
print(frame.tail(5).to_string(index=False))
```

## Troubleshooting and reproducibility

- **Access error** — Check the provider’s availability and your access rights. For HTTP 429, wait before retrying. Keep certificate verification enabled.
- **Empty or changed output** — Compare the source release with the expected fields above. Review the parser before filling gaps or treating missing values as zero.
- **Revision history** — Archive dated copies outside Git and record the retrieval date and source release. Re-running the same query can revise prior periods.

The repository tracks code and declared reference files. Credentials, local inputs, downloaded data, logs and virtual environments stay out of Git. Review the original provider’s terms before sharing derived data.
