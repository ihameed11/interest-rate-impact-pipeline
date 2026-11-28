"""
Phase 6: follow-up analysis on the results stored in PostgreSQL.

The Spark jobs wrote their results into PostgreSQL. This script:
  1. reads them back with SQL and exports each table to CSV
  2. tests whether the before/after differences are statistically real
       - RQ1: difference-in-differences regression with company fixed effects
       - RQ2/RQ3: Wilcoxon signed-rank tests on each company's own change
  3. draws the figures for the report
  4. writes a short summary of every number used in the report

Outputs go to analysis/output/ (CSV files, PNG figures, findings.md).

Usage (from the project folder, cluster running, .venv active):
  python3 -m analysis.followup_analysis
"""
import os
from pathlib import Path

import matplotlib
matplotlib.use("Agg")  # draw to files, no window needed
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import statsmodels.formula.api as smf
from scipy import stats
from sqlalchemy import create_engine

from src.common import config  # loads .env

OUT = config.PROJECT_ROOT / "analysis" / "output"
OUT.mkdir(parents=True, exist_ok=True)
MIN_REVENUE_2021 = 100_000_000
NOTES = []  # lines for findings.md


def note(text=""):
    print(text)
    NOTES.append(text)


def engine():
    user, pwd, db = (os.environ[k] for k in ("POSTGRES_USER", "POSTGRES_PASSWORD", "POSTGRES_DB"))
    host = os.environ.get("POSTGRES_HOST", "localhost")
    return create_engine(f"postgresql+psycopg://{user}:{pwd}@{host}:5432/{db}")


# Ratios with a tiny denominator explode (e.g. interest paid on almost no debt gives a
# "cost of debt" of 900%). Values outside these economically plausible ranges are
# treated as data errors and dropped before testing; the rest are then winsorized.
PLAUSIBLE = {
    "cost_of_debt": (0.0, 0.25),        # 0% to 25% interest per year
    "interest_coverage": (-20.0, 100.0),  # operating income / interest expense
}


def plausible(d, col):
    lo, hi = PLAUSIBLE.get(col, (None, None))
    return d if lo is None else d[d[col].between(lo, hi)]


def winsorize(s, lower=0.01, upper=0.99):
    """Cap extreme values at the 1st and 99th percentile (standard in finance research)."""
    lo, hi = s.quantile([lower, upper])
    return s.clip(lo, hi)


# --------------------------------------------------------------------- 1. read
def load(db):
    tables = ["rq1_interest_burden", "rq2_sector_profitability",
              "rq3_financial_health", "rq3_zombie_firms"]
    data = {t: pd.read_sql(f"SELECT * FROM {t}", db) for t in tables}

    # Company-level panel: established, non-financial, non-shell companies.
    data["panel"] = pd.read_sql(f"""
        WITH established AS (
            SELECT DISTINCT cik FROM company_ratios
            WHERE fy = 2021 AND revenue >= {MIN_REVENUE_2021}
              AND NOT is_financial AND NOT is_shell)
        SELECT r.cik, r.name, r.ticker, r.sector, r.fy, r.rate_period, r.avg_policy_rate,
               r.is_ireland, r.cost_of_debt, r.interest_coverage, r.net_margin, r.roa,
               r.cash_to_assets, r.current_ratio, r.debt_to_assets, r.altman_z
        FROM company_ratios r JOIN established e USING (cik)
        WHERE r.total_assets > 0""", db)

    for name, df in data.items():
        df.to_csv(OUT / f"{name}.csv", index=False)
    note(f"Exported {len(data)} tables to CSV; company panel has {len(data['panel']):,} company-years.")
    return data


# --------------------------------------------------------------------- 2. stats
def rq1_did(panel):
    """
    Difference-in-differences: did the cost of debt (and interest coverage) change
    MORE for companies that were highly indebted in 2021?
      outcome = company effect + high_rate_period + high_rate_period x debt group
    Company fixed effects remove everything constant about each company; standard
    errors are clustered by company.
    """
    note("\n## RQ1 - Difference-in-differences (company fixed effects, clustered SE)")
    base = panel[panel.fy == 2021].dropna(subset=["debt_to_assets"])
    base = base.assign(debt_group=pd.qcut(base.debt_to_assets, 3, labels=["low", "medium", "high"]))
    df = (panel[panel.rate_period.isin(["low", "high"])]
          .merge(base[["cik", "debt_group"]], on="cik"))
    df["post"] = (df.rate_period == "high").astype(int)

    for outcome in ["cost_of_debt", "interest_coverage"]:
        d = plausible(df.dropna(subset=[outcome]), outcome).copy()
        d["y"] = winsorize(d[outcome])
        if outcome == "cost_of_debt":
            d["y"] *= 100  # in percentage points
        model = smf.ols("y ~ post + post:C(debt_group, Treatment('low')) + C(cik)", data=d)
        res = model.fit(cov_type="cluster", cov_kwds={"groups": d["cik"]})
        note(f"\nOutcome: {outcome} ({'percentage points' if outcome == 'cost_of_debt' else 'times'}), "
             f"n = {int(res.nobs):,} company-years, {d.cik.nunique():,} companies")
        for term in res.params.index:
            if term.startswith("post"):
                note(f"  {term:<55} {res.params[term]:>8.3f}   p = {res.pvalues[term]:.4f}")


def paired_change(panel, col, label, scale=100):
    """Each company's average in the low-rate vs high-rate years, then a Wilcoxon test."""
    d = panel.dropna(subset=[col]).copy()
    d[col] = winsorize(d[col])
    d = (d[d.rate_period.isin(["low", "high"])]
         .groupby(["cik", "rate_period"])[col].mean().unstack().dropna())
    change = (d["high"] - d["low"]) * scale
    stat, p = stats.wilcoxon(change)
    note(f"  {label:<38} median change {change.median():+7.2f}   "
         f"({len(change):,} companies, Wilcoxon p = {p:.4f})")
    return change


def rq2_rq3_tests(panel):
    note("\n## RQ2/RQ3 - Change within each company, low-rate vs high-rate years")
    paired_change(panel, "net_margin", "Net margin (percentage points)")
    paired_change(panel, "roa", "ROA (percentage points)")
    paired_change(panel, "cash_to_assets", "Cash / assets (percentage points)")
    paired_change(panel, "current_ratio", "Current ratio (times)", scale=1)
    paired_change(panel, "altman_z", "Altman Z'' score", scale=1)


# --------------------------------------------------------------------- 3. figures
def figures(data):
    rq1, rq2, rq3 = data["rq1_interest_burden"], data["rq2_sector_profitability"], data["rq3_financial_health"]
    order = ["low debt", "medium debt", "high debt"]

    # Figure 1: policy rate vs median cost of debt by debt group
    fig, ax = plt.subplots(figsize=(7, 4))
    for g in order:
        s = rq1[rq1.debt_group_2021 == g].sort_values("fy")
        ax.plot(s.fy, s.median_cost_of_debt_pct, marker="o", label=f"Cost of debt, {g}")
    rates = rq1.drop_duplicates("fy").sort_values("fy")
    ax.plot(rates.fy, rates.avg_policy_rate, "k--", label="US policy rate (EFFR)")
    ax.set(xlabel="Fiscal year", ylabel="%", title="Policy rate and median cost of debt")
    ax.legend(fontsize=8); ax.grid(alpha=.3)
    fig.tight_layout(); fig.savefig(OUT / "fig1_cost_of_debt.png", dpi=200); plt.close(fig)

    # Figure 2: interest coverage by debt group
    fig, ax = plt.subplots(figsize=(7, 4))
    for g in order:
        s = rq1[rq1.debt_group_2021 == g].sort_values("fy")
        ax.plot(s.fy, s.median_interest_coverage, marker="o", label=g)
    ax.axvspan(2022.5, 2025.5, alpha=.08, color="red", label="high-rate years")
    ax.set(xlabel="Fiscal year", ylabel="times", title="Median interest coverage by 2021 debt level")
    ax.legend(fontsize=8); ax.grid(alpha=.3)
    fig.tight_layout(); fig.savefig(OUT / "fig2_interest_coverage.png", dpi=200); plt.close(fig)

    # Figure 3: change in median net margin by sector
    s = rq2.sort_values("net_margin_change_pp")
    fig, ax = plt.subplots(figsize=(7, 4))
    ax.barh(s.sector, s.net_margin_change_pp,
            color=np.where(s.net_margin_change_pp < 0, "#c0392b", "#27ae60"))
    ax.axvline(0, color="k", lw=.8)
    ax.set(xlabel="Change in median net margin (percentage points)",
           title="Net margin: high-rate (2023-25) vs low-rate (2019-21) years")
    fig.tight_layout(); fig.savefig(OUT / "fig3_sector_margins.png", dpi=200); plt.close(fig)

    # Figure 4: financial health over time
    allc = rq3[rq3.group == "all companies"].sort_values("fy")
    fig, axes = plt.subplots(1, 3, figsize=(11, 3.5))
    for ax, col, title in zip(axes,
                              ["median_cash_to_assets_pct", "pct_distress_zone", "pct_zombie"],
                              ["Median cash / assets (%)", "In Altman distress zone (%)", "Zombie companies (%)"]):
        ax.plot(allc.fy, allc[col], marker="o")
        ax.set(title=title, xlabel="Fiscal year"); ax.grid(alpha=.3)
    fig.tight_layout(); fig.savefig(OUT / "fig4_financial_health.png", dpi=200); plt.close(fig)
    note("\nFigures saved: fig1_cost_of_debt, fig2_interest_coverage, fig3_sector_margins, fig4_financial_health")


def main():
    db = engine()
    data = load(db)
    rq1_did(data["panel"])
    rq2_rq3_tests(data["panel"])
    figures(data)
    (OUT / "findings.md").write_text("# Follow-up analysis results\n\n" + "\n".join(NOTES) + "\n")
    print(f"\nAll outputs in {OUT}")


if __name__ == "__main__":
    main()
