-- Optional: ensure privileges
GRANT ALL PRIVILEGES ON DATABASE analytics TO postgres;

-- Reports (matches your DAG's REPORTS_COLS plus the other seriousness fields you already had)
CREATE TABLE IF NOT EXISTS public.openfda_reports (
  -- primary key as TEXT so values like '5801206-7' are valid
  safetyreportid              TEXT PRIMARY KEY,

  -- core dates/flags
  receivedate                 DATE NOT NULL,
  receiptdate                 DATE

  -- seriousness flags
  serious                     SMALLINT,
  seriousnesscongenitalanom   SMALLINT,
  seriousnessdeath            SMALLINT,
  seriousnessdisabling        SMALLINT,
  seriousnesshospitalization  SMALLINT,
  seriousnesslifethreatening  SMALLINT,
  seriousnessother            SMALLINT,

  -- strings
  companynumb                 TEXT,
  senderorganization          TEXT,
  transmissiondate            DATE,

  --  REPORTS_COLS ***
  safetyreportversion         TEXT,
  primarysourcecountry        TEXT,
  occurcountry                TEXT,
  reporttype                  TEXT,
  fulfillexpeditecriteria     SMALLINT,
  duplicate                   SMALLINT,
  patientonsetage             TEXT,
  patientonsetageunit         SMALLINT,
  patientweight               TEXT,
  patientsex                  SMALLINT
);

CREATE INDEX IF NOT EXISTS idx_openfda_reports_receivedate
ON public.openfda_reports (receivedate);

-- Reactions (FK type must match reports.safetyreportid)
CREATE TABLE IF NOT EXISTS public.openfda_reactions (
  safetyreportid  TEXT NOT NULL,
  reaction        TEXT NOT NULL,
  PRIMARY KEY (safetyreportid, reaction),
  FOREIGN KEY (safetyreportid)
    REFERENCES public.openfda_reports(safetyreportid) ON DELETE CASCADE
);

-- Drugs (FK type must match reports.safetyreportid)
CREATE TABLE IF NOT EXISTS public.openfda_drugs (
  safetyreportid    TEXT NOT NULL,
  medicinalproduct  TEXT NOT NULL,
  role_cod          TEXT,
  PRIMARY KEY (safetyreportid, medicinalproduct, role_cod),
  FOREIGN KEY (safetyreportid)
    REFERENCES public.openfda_reports(safetyreportid) ON DELETE CASCADE
);

-- Watermark
CREATE TABLE IF NOT EXISTS public.openfda_watermarks (
  source_key         TEXT PRIMARY KEY,
  last_received_date DATE NOT NULL
);
