"""
dags/openfda_etl.py

Pulls FDA FAERS drug event reports for a date window, flattens the JSON
into three tables (reports, reactions, drugs), upserts to Postgres, and advances
a watermark for the next run.
"""

from __future__ import annotations
import os
import time
import math
import tempfile
from datetime import datetime, date, timedelta
from typing import Any, Dict, List, Tuple, Optional
import logging
import requests
import pandas as pd
from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from urllib.parse import quote_plus

# -----------------------------------
# Config
# -----------------------------------
CONN_ID = "analytics_db"
WM_SOURCE_KEY = "openfda_drug_event"

BASE_URL = os.getenv("OPENFDA_BASE_URL", "https://api.fda.gov/drug/event.json")
API_KEY = os.getenv("OPENFDA_API_KEY")
PAGE_SIZE = int(os.getenv("OPENFDA_PAGE_SIZE", "200"))           # keep light by default
MAX_PAGES = int(os.getenv("OPENFDA_MAX_PAGES", "100"))           # 1 = only the first page
START_DATE = os.getenv("OPENFDA_START_DATE", "20150102")
MAX_WINDOW_DAYS = int(os.getenv("OPENFDA_WINDOW_DAYS", "1"))   # clamp queries to a tiny window
HEADERS = {"User-Agent": "airflow-openfda-etl/1.0"}

TASK_RETRIES = int(os.getenv("OPENFDA_TASK_RETRIES", "2"))
TASK_RETRY_DELAY_SEC = int(os.getenv("OPENFDA_TASK_RETRY_DELAY_SEC", "30"))
HTTP_TIMEOUT_SEC = int(os.getenv("OPENFDA_HTTP_TIMEOUT_SEC", "30"))

# Final table column order (must match DB schema)
REPORTS_COLS = [
    "safetyreportid",
    "safetyreportversion",
    "primarysourcecountry",
    "occurcountry",
    "transmissiondate",
    "reporttype",
    "serious",
    "seriousnessdeath",
    "seriousnesshospitalization",
    "seriousnessother",
    "receivedate",
    "receiptdate",
    "fulfillexpeditecriteria",
    "companynumb",
    "duplicate",
    "patientonsetage",
    "patientonsetageunit",
    "patientweight",
    "patientsex",
    "senderorganization",
]

logger = logging.getLogger("openfda_etl")
logger.setLevel(logging.INFO)

# -----------------------------------
# Utils
# -----------------------------------
def date_to_str(d: date) -> str:
    """Format date as YYYYMMDD for OpenFDA range queries."""
    return d.strftime("%Y%m%d")

def str_to_date(s: Optional[str]) -> Optional[date]:
    """Parse 'YYYYMMDD' or ISO 'YYYY-MM-DD' into a date (or None)."""
    if not s:
        return None
    s = s.strip()
    if len(s) == 10 and "-" in s:
        try:
            return datetime.strptime(s, "%Y-%m-%d").date()
        except ValueError:
            pass
    try:
        return date(int(s[:4]), int(s[4:6]), int(s[6:8]))
    except Exception:
        return None

def _to_smallint(v: Any) -> Optional[int]:
    """Coerce values like '1', '2.0', 0.0, True -> int, else None."""
    if v is None:
        return None
    s = str(v).strip()
    if s == "":
        return None
    try:
        return int(float(s))
    except Exception:
        return None

# -----------------------------------
# DB Manager
# -----------------------------------
class DatabaseManager:
    def __init__(self):
        self.hook = PostgresHook(postgres_conn_id=CONN_ID)

    def get_watermark(self) -> Optional[date]:
        sql = """
        SELECT last_received_date
        FROM public.openfda_watermarks
        WHERE source_key = %s
        """
        rec = self.hook.get_first(sql, parameters=(WM_SOURCE_KEY,))
        return rec[0] if rec and rec[0] else None

    def set_watermark(self, watermark_date: date) -> None:
        sql = """
        INSERT INTO public.openfda_watermarks(source_key, last_received_date)
        VALUES (%s, %s)
        ON CONFLICT (source_key) DO UPDATE
        SET last_received_date = EXCLUDED.last_received_date
        """
        self.hook.run(sql, parameters=(WM_SOURCE_KEY, watermark_date))

# -----------------------------------
# API Client
# -----------------------------------
class OpenFDAClient:
    """HTTP client with retry/backoff for the OpenFDA drug events endpoint."""
    def __init__(self):
        self.base_params: Dict[str, Any] = {"limit": PAGE_SIZE}
        if API_KEY:
            self.base_params["api_key"] = API_KEY
        self.session = requests.Session()
        retries = Retry(
            total=5,
            connect=3,
            read=3,
            backoff_factor=0.5,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=("GET",),
            respect_retry_after_header=True,
        )
        adapter = HTTPAdapter(max_retries=retries)
        self.session.mount("http://", adapter)
        self.session.mount("https://", adapter)

    def get_drug_events(self, from_date: str, to_date: str) -> List[Dict[str, Any]]:
        """Fetch results across pages, honoring MAX_PAGES to keep runs light."""
        params = {**self.base_params, "search": f"receivedate:[{from_date}+TO+{to_date}]"}
        first = self._make_request(params)
        if not isinstance(first, dict):
            return []

        results = list(first.get("results") or [])
        total = (first.get("meta") or {}).get("results", {}).get("total")
        logger.info("OpenFDA: total=%s window=%s..%s fetched=%s", total, from_date, to_date, len(results))
        if not isinstance(total, int) or total <= len(results):
            return results

        pages_to_fetch = max(1, min(MAX_PAGES, math.ceil(total / PAGE_SIZE)))
        for page in range(1, pages_to_fetch):
            time.sleep(0.2)  # be nice to the API
            page_json = self._make_request({**params, "skip": page * PAGE_SIZE})
            if isinstance(page_json, dict) and page_json.get("results"):
                results.extend(page_json["results"])
            else:
                break
        return results

    def _make_request(self, params: Dict[str, Any]) -> Dict[str, Any]:
        """
        Build the OpenFDA URL so `search` keeps literal ':', '[', ']' and '+'
        e.g. search=receivedate:[YYYYMMDD+TO+YYYYMMDD]
        Other params (limit, api_key, skip, etc.) are safely URL-encoded.
        """
        search_raw = str(params.get("search", ""))
        search_q = search_raw.replace(" ", "+")
        qs_parts = [f"search={search_q}"]
        for k, v in params.items():
            if k == "search":
                continue
            qs_parts.append(f"{k}={quote_plus(str(v))}")
        url = f"{BASE_URL}?{'&'.join(qs_parts)}"

        try:
            r = self.session.get(url, headers=HEADERS, timeout=HTTP_TIMEOUT_SEC)
            r.raise_for_status()
            log_url = url
            if "api_key=" in log_url:
                log_url = log_url.split("api_key=")[0] + "api_key=***"
            print(f"Request URL: {log_url}")
            return r.json()
        except Exception:
            logger.exception("OpenFDA request failed")
            return {}

# -----------------------------------
# Transformer
# -----------------------------------
class DataProcessor:
    @staticmethod
    def flatten_drug_events(results: List[Dict[str, Any]]) -> Tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
        """Flatten raw FAERS events into three DataFrames."""
        reports_data: List[Dict[str, Any]] = []
        reactions_data: List[Dict[str, Any]] = []
        drugs_data: List[Dict[str, Any]] = []

        for event in results:
            report_id_raw = (event.get("safetyreportid") or "").strip()
            if not report_id_raw:
                continue  # skip rows without ID

            # Sub-objects
            primarysource = (event.get("primarysource") or {}) or {}
            sender = (event.get("sender") or {}) or {}
            patient = (event.get("patient") or {}) or {}

            # Core report fields -> match REPORTS_COLS / DB schema
            reports_data.append({
                "safetyreportid": report_id_raw,  # TEXT to support IDs like "5801206-7"
                "safetyreportversion": (event.get("safetyreportversion") or None),
                "primarysourcecountry": (primarysource.get("reportercountry") or None),
                "occurcountry": (event.get("occurcountry") or None),
                "transmissiondate": str_to_date(event.get("transmissiondate")),
                "reporttype": (event.get("reporttype") or None),
                "serious": _to_smallint(event.get("serious")),
                "seriousnessdeath": _to_smallint(event.get("seriousnessdeath")),
                "seriousnesshospitalization": _to_smallint(event.get("seriousnesshospitalization")),
                "seriousnessother": _to_smallint(event.get("seriousnessother")),
                "receivedate": str_to_date(event.get("receivedate")),
                "receiptdate": str_to_date(event.get("receiptdate")),
                "fulfillexpeditecriteria": _to_smallint(event.get("fulfillexpeditecriteria")),
                "companynumb": (event.get("companynumb") or None),
                "duplicate": _to_smallint(event.get("duplicate")),
                "patientonsetage": (patient.get("patientonsetage") or None),
                "patientonsetageunit": _to_smallint(patient.get("patientonsetageunit")),
                "patientweight": (patient.get("patientweight") or None),
                "patientsex": _to_smallint(patient.get("patientsex")),
                "senderorganization": (sender.get("senderorganization") or None),
            })

            # Reactions
            for reaction in (patient.get("reaction") or []) or []:
                rx = (
                    reaction.get("reactionmeddrapt")
                    or reaction.get("reactionpt")
                    or reaction.get("reactionmeddraversionpt")
                )
                if rx:
                    reactions_data.append({"safetyreportid": report_id_raw, "reaction": str(rx).strip()})

            # Drugs
            for drug in (patient.get("drug") or []) or []:
                drugs_data.append({
                    "safetyreportid": report_id_raw,
                    "medicinalproduct": (drug.get("medicinalproduct") or "").strip(),
                    "role_cod": (
                        drug.get("drugcharacterization")
                        or drug.get("drugcharacterizationcode")
                        or drug.get("role_cod")
                        or ""
                    ).strip(),
                })

        # Build DataFrames with correct columns
        df_reports = pd.DataFrame.from_records(reports_data, columns=REPORTS_COLS) if reports_data else pd.DataFrame(columns=REPORTS_COLS)
        df_reactions = pd.DataFrame.from_records(reactions_data, columns=["safetyreportid", "reaction"]) if reactions_data else pd.DataFrame(columns=["safetyreportid","reaction"])
        df_drugs = pd.DataFrame.from_records(drugs_data, columns=["safetyreportid", "medicinalproduct", "role_cod"]) if drugs_data else pd.DataFrame(columns=["safetyreportid","medicinalproduct","role_cod"])

        # De-dupe
        if not df_reports.empty:
            df_reports = df_reports.sort_values("receivedate", na_position="last").drop_duplicates("safetyreportid", keep="last")
        if not df_reactions.empty:
            df_reactions = df_reactions.drop_duplicates(["safetyreportid", "reaction"], keep="last")
        if not df_drugs.empty:
            df_drugs = df_drugs.drop_duplicates(["safetyreportid", "medicinalproduct", "role_cod"], keep="last")

        # Ensure dtypes for smallints (nullable int)
        smallint_cols = [
            "serious",
            "seriousnessdeath",
            "seriousnesshospitalization",
            "seriousnessother",
            "fulfillexpeditecriteria",
            "duplicate",
            "patientonsetageunit",
            "patientsex",
        ]
        for c in smallint_cols:
            if c in df_reports.columns and not df_reports.empty:
                df_reports[c] = pd.to_numeric(df_reports[c], errors="coerce").astype("Int64")

        return df_reports, df_reactions, df_drugs

# -----------------------------------
# DAG
# -----------------------------------
@dag(
    dag_id="openfda_etl",
    start_date=datetime(2015, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["openfda", "etl"],
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=60),
    default_args={
        "retries": TASK_RETRIES,
        "retry_delay": timedelta(seconds=TASK_RETRY_DELAY_SEC),
    },
)
def openfda_etl_dag():
    """DAG graph: determine_date_range → extract → transform → load → update_watermark"""

    @task
    def determine_date_range() -> Dict[str, str]:
        """Compute [from_date, to_date] in YYYYMMDD based on watermark."""
        db = DatabaseManager()
        last_processed = db.get_watermark()

        start_date_val = last_processed or str_to_date(START_DATE) or date(2015, 1, 1)
        end_date_val = date.today() - timedelta(days=1)

        # clamp to small window
        if (end_date_val - start_date_val).days > MAX_WINDOW_DAYS:
            end_date_val = start_date_val + timedelta(days=MAX_WINDOW_DAYS)

        if start_date_val > end_date_val:
            start_date_val = end_date_val

        window = {"from_date": date_to_str(start_date_val), "to_date": date_to_str(end_date_val)}
        logger.info("Window: %s", window)
        return window

    @task
    def extract_events(date_range: Dict[str, str]) -> List[Dict[str, Any]]:
        client = OpenFDAClient()
        return client.get_drug_events(date_range["from_date"], date_range["to_date"]) or []

    @task
    def transform_events(events: List[Dict[str, Any]]) -> Dict[str, Any]:
        """Return JSON-serializable payload with tmp CSV paths. (XCom - JSON.)"""
        if not events:
            return {"has_data": False}

        reports_df, reactions_df, drugs_df = DataProcessor.flatten_drug_events(events)

        def _write_tmp(df: pd.DataFrame, suffix: str) -> Optional[str]:
            """Write a DataFrame to a tmp CSV with explicit NULL markers. Return path."""
            if df.empty:
                return None
            tmp = tempfile.NamedTemporaryFile("w+", delete=False, suffix=suffix)
            if suffix == ".reports.csv":
                df = df[REPORTS_COLS]
            df.to_csv(tmp.name, index=False, header=False, na_rep="\\N")
            tmp.close()
            return tmp.name

        reports_csv = _write_tmp(reports_df, ".reports.csv")
        reactions_csv = _write_tmp(reactions_df, ".reactions.csv")
        drugs_csv = _write_tmp(drugs_df, ".drugs.csv")

        # Compute max receivedate from raw events (for watermark)
        max_date = max((str_to_date(e.get("receivedate")) for e in events if e.get("receivedate")), default=None)

        out = {
            "has_data": True,
            "reports_csv": reports_csv,
            "reactions_csv": reactions_csv,
            "drugs_csv": drugs_csv,
            "max_receivedate": max_date.isoformat() if isinstance(max_date, date) else None,
        }
        logger.info("Transform output (paths redacted): %s", {k: v for k, v in out.items() if not (isinstance(v, str) and v.endswith(".csv"))})
        return out

    @task
    def load_data(transformed: Dict[str, Any]) -> Dict[str, int]:
        if not transformed.get("has_data"):
            return {"reports_loaded": 0, "reactions_loaded": 0, "drugs_loaded": 0}

        reports_csv = transformed.get("reports_csv")
        reactions_csv = transformed.get("reactions_csv")
        drugs_csv = transformed.get("drugs_csv")

        hook = PostgresHook(postgres_conn_id=CONN_ID)
        conn = hook.get_conn()
        conn.autocommit = False
        cur = conn.cursor()

        try:
            # 1) Staging tables
            cur.execute("""
                CREATE TEMP TABLE stg_reports (LIKE public.openfda_reports INCLUDING ALL) ON COMMIT DROP;
                CREATE TEMP TABLE stg_reactions (LIKE public.openfda_reactions INCLUDING ALL) ON COMMIT DROP;
                CREATE TEMP TABLE stg_drugs (LIKE public.openfda_drugs INCLUDING ALL) ON COMMIT DROP;
            """)

            # 2) COPY with explicit columns in the exact order of CSV
            if reports_csv and os.path.exists(reports_csv) and os.path.getsize(reports_csv) > 0:
                with open(reports_csv, "r") as f:
                    cur.copy_expert(
                        f"COPY stg_reports ({', '.join(REPORTS_COLS)}) FROM STDIN WITH (FORMAT CSV, NULL '\\N')",
                        f,
                    )

            if reactions_csv and os.path.exists(reactions_csv) and os.path.getsize(reactions_csv) > 0:
                with open(reactions_csv, "r") as f:
                    cur.copy_expert(
                        "COPY stg_reactions (safetyreportid, reaction) FROM STDIN WITH (FORMAT CSV, NULL '\\N')",
                        f,
                    )

            if drugs_csv and os.path.exists(drugs_csv) and os.path.getsize(drugs_csv) > 0:
                with open(drugs_csv, "r") as f:
                    cur.copy_expert(
                        "COPY stg_drugs (safetyreportid, medicinalproduct, role_cod) FROM STDIN WITH (FORMAT CSV, NULL '\\N')",
                        f,
                    )

            # 3) Upserts
            cols_to_update = [c for c in REPORTS_COLS if c != "safetyreportid"]
            set_clause = ", ".join([f"{c} = EXCLUDED.{c}" for c in cols_to_update])

            cur.execute(f"""
                INSERT INTO public.openfda_reports AS t ({', '.join(REPORTS_COLS)})
                SELECT {', '.join(REPORTS_COLS)} FROM stg_reports
                ON CONFLICT (safetyreportid) DO UPDATE
                SET {set_clause};
            """)

            cur.execute("""
                INSERT INTO public.openfda_reactions (safetyreportid, reaction)
                SELECT safetyreportid, reaction FROM stg_reactions
                ON CONFLICT (safetyreportid, reaction) DO NOTHING;
            """)

            cur.execute("""
                INSERT INTO public.openfda_drugs (safetyreportid, medicinalproduct, role_cod)
                SELECT safetyreportid, medicinalproduct, role_cod FROM stg_drugs
                ON CONFLICT (safetyreportid, medicinalproduct, role_cod) DO NOTHING;
            """)

            # Counts from staging
            cur.execute("SELECT COUNT(*) FROM stg_reports;")
            reports_loaded = cur.fetchone()[0] or 0
            cur.execute("SELECT COUNT(*) FROM stg_reactions;")
            reactions_loaded = cur.fetchone()[0] or 0
            cur.execute("SELECT COUNT(*) FROM stg_drugs;")
            drugs_loaded = cur.fetchone()[0] or 0

            conn.commit()
            return {
                "reports_loaded": reports_loaded,
                "reactions_loaded": reactions_loaded,
                "drugs_loaded": drugs_loaded,
            }
        except Exception:
            conn.rollback()
            logger.exception("Load failed; rolled back.")
            raise
        finally:
            conn.close()

    @task
    def update_watermark(
        date_range: Dict[str, str],
        transformed: Dict[str, Any],
        load_stats: Dict[str, int],
    ) -> str:
        if not transformed.get("has_data"):
            return f"No new data for {date_range['from_date']} to {date_range['to_date']}"

        max_date_str = transformed.get("max_receivedate")
        if not max_date_str:
            return "Watermark not updated - no valid receivedate found"

        md = max_date_str.replace("-", "")
        max_dt = str_to_date(md)
        if not max_dt:
            return "Watermark not updated - could not parse max_receivedate"

        DatabaseManager().set_watermark(max_dt)
        return (
            f"Watermark updated to {max_dt}. "
            f"Loaded: {load_stats.get('reports_loaded', 0)} reports, "
            f"{load_stats.get('reactions_loaded', 0)} reactions, "
            f"{load_stats.get('drugs_loaded', 0)} drugs"
        )

    # DAG graph
    window = determine_date_range()
    raw = extract_events(window)
    shaped = transform_events(raw)
    stats = load_data(shaped)
    update_watermark(window, shaped, stats)

openfda_etl_dag = openfda_etl_dag()
