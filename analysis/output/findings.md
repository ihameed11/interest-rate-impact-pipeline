# Follow-up analysis results

Exported 5 tables to CSV; company panel has 14,345 company-years.

## RQ1 - Difference-in-differences (company fixed effects, clustered SE)

Outcome: cost_of_debt (percentage points), n = 3,253 company-years, 847 companies
  post                                                      22.440   p = 0.2775
  post:C(debt_group, Treatment('low'))[T.medium]           -21.920   p = 0.3248
  post:C(debt_group, Treatment('low'))[T.high]             -20.216   p = 0.4185

Outcome: interest_coverage (times), n = 5,181 company-years, 1,213 companies
  post                                                       6.783   p = 0.3820
  post:C(debt_group, Treatment('low'))[T.medium]            -4.129   p = 0.6140
  post:C(debt_group, Treatment('low'))[T.high]              -5.354   p = 0.5076

## RQ2/RQ3 - Change within each company, low-rate vs high-rate years
  Net margin (percentage points)         median change   +0.76   (2,085 companies, Wilcoxon p = 0.0000)
  ROA (percentage points)                median change   +0.42   (2,091 companies, Wilcoxon p = 0.1753)
  Cash / assets (percentage points)      median change   -1.29   (1,896 companies, Wilcoxon p = 0.0000)
  Current ratio (times)                  median change   -0.10   (2,059 companies, Wilcoxon p = 0.0000)
  Altman Z'' score                       median change   -0.13   (1,445 companies, Wilcoxon p = 0.0000)

Figures saved: fig1_cost_of_debt, fig2_interest_coverage, fig3_sector_margins, fig4_financial_health
