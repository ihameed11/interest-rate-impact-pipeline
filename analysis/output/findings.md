# Follow-up analysis results

Exported 5 tables to CSV; company panel has 14,345 company-years.

## RQ1 - Difference-in-differences (company fixed effects, clustered SE)

Outcome: cost_of_debt (percentage points), n = 2,973 company-years, 791 companies
  post                                                       2.439   p = 0.0000
  post:C(debt_group, Treatment('low'))[T.medium]            -1.153   p = 0.0180
  post:C(debt_group, Treatment('low'))[T.high]              -1.245   p = 0.0109

Outcome: interest_coverage (times), n = 4,618 company-years, 1,147 companies
  post                                                      -3.040   p = 0.0261
  post:C(debt_group, Treatment('low'))[T.medium]             2.732   p = 0.0769
  post:C(debt_group, Treatment('low'))[T.high]               3.591   p = 0.0133

## RQ2/RQ3 - Change within each company, low-rate vs high-rate years
  Net margin (percentage points)         median change   +0.67   (2,085 companies, Wilcoxon p = 0.0000)
  ROA (percentage points)                median change   +0.44   (2,091 companies, Wilcoxon p = 0.1273)
  Cash / assets (percentage points)      median change   -1.29   (1,896 companies, Wilcoxon p = 0.0000)
  Current ratio (times)                  median change   -0.10   (2,059 companies, Wilcoxon p = 0.0000)
  Altman Z'' score                       median change   -0.13   (1,445 companies, Wilcoxon p = 0.0000)

Figures saved: fig1_cost_of_debt, fig2_interest_coverage, fig3_sector_margins, fig4_financial_health
