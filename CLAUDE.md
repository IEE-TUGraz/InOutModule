# CLAUDE.md — InOutModule

This file provides guidance to Claude Code when working with code in this directory.
See `README.md` for usage, key concepts, and data structure.

## Architecture Notes

### CaseStudy

- Sequential reads happen first (`Global_Parameters`, `Global_Scenarios`, `Power_Parameters`), because subsequent file selection depends on `pEnable*` flags.
- All remaining files are read in parallel via `ThreadPoolExecutor` — order of assignment is non-deterministic, so no file read may depend on another parallel read.
- `Power_VRESProfiles.xlsx` and `Power_Inflows.xlsx` are **optional**: a missing file leaves the attribute set to `None` (it still exists, so `hasattr` is not enough). Every consumer (scaling, clustering, `filter_zone`, `merge_generators`, `to_full_hourly_model`, `write_caseStudy`) must check `is not None`; the LEGO `vres`/`storage` modules do the same, and `vres` raises if a VRES generator has neither a profile nor an inflow.
- `dPower_DemandNonDeferrable` (indexed by `rp, k, i`, column `value`) and `dPower_DemandSideManagementPerNode` (indexed by `i`, not time-dependent) are only read if `pEnableDSM` is set, otherwise both are `None` — consumers must check `is not None`. `pEnableDSM` has no default: a `Power_Parameters.xlsx` without that row raises a `KeyError`.
- `scale_CaseStudy()` multiplies `dPower_DemandNonDeferrable["value"]` by `power_scaling_factor` (like `dPower_Demand`) and `ShiftCost` by `cost_scaling_factor` only (not divided by `power_scaling_factor`, unlike the other per-MW costs). `MaximumShift` is a number of timesteps and is not scaled.
- `merge_single_node_buses()` merges `dPower_DemandSideManagementPerNode` via `_merge_demand_side_management_buses()`: `ShiftCost` is the average weighted by each bus's total demand (per scenario, plain average if there is none), `MaximumShift` the minimum. It needs the per-bus demand, so it must run **before** `dPower_Demand` is merged. Buses without a row (e.g., excluded) do not influence the result.
- Known gaps in the DSM tables: `dPower_DemandSideManagementPerNode` is **not** filtered by `filter_zone()`. `dPower_DemandNonDeferrable` is **not** aggregated by `apply_kmedoids_aggregation()`, so its `rp`/`k` no longer match `dPower_Demand` afterwards.
- `dPower_WeightsRP` is **computed** from `dPower_Hindex` (counting occurrences per `rp`); if a `Power_WeightsRP.xlsx` file also exists, it is read and compared — a mismatch triggers a warning but uses the **file** value, not the computed one.
- `merge_single_node_buses()` preserves the `z` (zone) column as a sorted unique union string of all merged zones (e.g. `"R1_R2"`). This is documented in root `CLAUDE.md` as well.
- `merge_single_node_buses()` finds all SN groups via union-find, then loops over the groups (in order of their first bus in `dPower_BusInfo`) for BusInfo/Network/generators, and afterwards merges `dPower_Demand` and (if available) `dPower_DemandNonDeferrable` through the shared `_merge_demand_buses()`. Demand metadata (`dataPackage`/`dataSource`/`scenario`) is joined per merged bus; unmerged buses keep theirs. Merged bus names are `"merged-"` + the first 5 (sorted) member names joined by `-`, plus `"+Nmore"` if the group has more than 5 buses (e.g. `merged-A-B-C-D-E+123more`). 
- `merge_generators()` collapses all generators sharing the same `(tec, i)` into one representative generator with ID `"{i}_{tec}"`. It must be called after construction (scaling is not required). VRESProfiles and Inflows are merged **before** VRES so that the original per-generator `MaxProd` weights are available for the capacity-factor weighted average. Generators in VRESProfiles/Inflows that have no matching entry in `dPower_VRES` (left-join miss) are grouped under `(tec=NaN, i=NaN)` — filter to a single scenario first to avoid mixing scenarios in the groupby.
- `filter_zone(zone)` keeps only buses whose `z` column exactly matches the given zone name(s). Cascade order: BusInfo → Network (both endpoints must survive) → ThermalGen / VRES / Storage (by `i`) → Demand incl. `dPower_DemandNonDeferrable` if available (by `i` index level) → VRESProfiles (by surviving VRES gen IDs) → Inflows (by union of surviving VRES + Storage gen IDs) → ImportExport (by `i` index level). `z` is an exact-match filter; merged-bus zone strings like `"R1_R2"` are not matched by `"R1"` alone.
- `shift_transition_matrix(positions, inplace=True, seed=42)` cyclically shifts every row of `rpTransitionMatrixAbsolute` right by `positions` (via `np.roll`, negative shifts left), normalizes, then rebuilds Hindex by Markov chain sampling from the shifted row distributions — anchoring the first period of each scenario to its original RP assignment. Recomputes `dPower_WeightsRP` and all three TM attributes from the new Hindex. The RNG seed defaults to 42.
- `perturb_transition_matrix(randomness, inplace=True, seed=42)` interpolates each row between its original distribution and a random draw: `new_prob = (1-randomness)*orig_prob + randomness*random_draw`, where `random_draw` is `n` uniform values normalized to sum to 1. `randomness=0.0` leaves the matrix unchanged; `randomness=1.0` replaces it fully. Rebuilds Hindex identically to `shift_transition_matrix` (Markov chain sampling, first period anchored, missing-RP correction loop). Uses a single RNG instance for both the random draws and the chain sampling.
- `CaseStudy.copy()` is a full `deepcopy` — safe to modify independently.
- `to_full_hourly_model()` processes each enabled scenario from `dGlobal_Scenarios` independently. It is a no-op (returns unchanged) if all scenarios are already hourly (no two p-values share the same 'k' within any scenario). The produced Hindex uses consecutive h0001…hN p-labels and k0001…kN k-labels per scenario, all mapped to rp01 with weight 1. `dPower_DemandNonDeferrable` (if available) is transformed together with `dPower_Demand`.
- Transition matrices (`rpTransitionMatrixAbsolute`, `rpTransitionMatrixRelativeTo`, `rpTransitionMatrixRelativeFrom`) are computed in the constructor and attached as attributes.

### ExcelReader

- Excel sheets whose name starts with `~` are silently skipped (used to disable scenarios in a multi-sheet file without deleting them).
- All Excel files have a version specifier in cell `C2` of each sheet. `check_LEGOExcel_version()` warns (or raises, if `fail_on_wrong_version=True`) on mismatch — wrong version can cause silent column misreads.
- The reader uses `calamine` engine (fast), not `openpyxl`.
- `compare_Excels()` returns `True` immediately if all xlsx parts except `docProps/` (timestamps) are byte-identical. Otherwise it compares cell by cell with openpyxl; formatting mismatches are cached per (source style IDs, target style IDs) pair because openpyxl style proxy access dominates runtime. openpyxl recomputes `max_row`, `max_column` and `column_groups` on every access (the latter cost quadratic time on wide sheets like `Power_Inflows`) — keep them hoisted out of the loops.

### ExcelWriter

- All cell styles, column definitions, and table layouts are declared in `TableDefinitions.xml`, not in Python code. When adding a new output table, define its columns there first.
- `CaseStudy` sets a missing optional file's dataframe to `None` (the attribute still exists), so `write_caseStudy` checks `getattr(cs, name, None) is not None`, never `hasattr` alone.
- `ExcelWriter.__init__()` parses the XML once and stores resolved objects (`self.columns`, `self.cell_styles`, etc.). Avoid re-instantiating per row.
- The editable install only exposes loose top-level modules (`ExcelReader`, `printer`, ...), not the `InOutModule` package. `ExcelWriter.py` therefore adds the parent folder to `sys.path` when run as a script; any other directly executed file using `InOutModule.*` imports needs the same.

### SQLiteWriter

- `model_to_sqlite()` automatically calls `add_objective_decomposition_to_sqlite()` and `add_dual_values_to_sqlite()` — these do not need to be called separately.
- `add_constraints_to_sqlite()` is opt-in (`save_constraints=True`) because it is slow and large for big models. `terms` is built from `generate_standard_repn` (fixed variables are folded into the constant); nonlinear bodies (SOCP) fall back to `str(expr)`. Bounds refer to the Pyomo body, so constants may appear in `terms` instead of `lb`/`ub`.
- `add_run_parameters_to_sqlite()` stores all run configuration in the `run_parameters` table. Evaluation scripts should read from this table (more reliable than filename parsing).
- `add_solver_statistics_to_sqlite()` adds the machine columns from `machine_info()` (CPU model: Windows registry `ProcessorNameString`, Linux `/proc/cpuinfo`; cores/affinity via `psutil`) and the resource columns from `lego.solver_attributes` (`Threads`, `MaxMemUsed` — Gurobi path only) and `process_memory_gb()` (shared with `research/MK/Markov.py`; Windows `peak_wset`, Linux `ru_maxrss` in kB). `None` values are dropped, so the columns may be missing (non-Gurobi solvers, old files). `process_peak_rss_gb` is the process-lifetime peak, so it covers model building and all earlier solves of the same process.
- Pyomo component types not handled by the writer emit a `printer.warning()` and are skipped silently — add new `case` branches if new Pyomo types need to be stored.

### Utilities

- `inflowsToCapacityFactors()` joins inflows onto `vresProfiles_df` by dividing by `MaxProd`; generators with missing or zero `MaxProd` are dropped with a warning.
- `capacityFactorsToInflows()` is the inverse; the `remove_Inflows_from_VRESProfiles_inplace` flag modifies the input DataFrame in place when set.
- `plot_transition_matrix()` emits **two** figures per call — a row-normalised ("from" perspective) and a column-normalised ("to" perspective) version — via the inner `_render()` helper. When `output` is given, `os.path.splitext` inserts a `-rowNorm` / `-colNorm` suffix before the extension (e.g. `MK-foo.png` → `MK-foo-rowNorm.png`, `MK-foo-colNorm.png`). Colour intensity and the per-cell percentage encode the respective normalisation; absolute counts and the row/col/grand totals are identical between the two. Cell text flips from black to white where the Blue fill is too dark to read on (perceived luminance `0.299·R + 0.587·G + 0.114·B < 0.5`). It passes `bbox=[0, 0, 1, 1]` to `ax.table()` so the table is forced to fill the entire Axes — without it, matplotlib sizes table rows from font metrics rather than the Axes height, leaving large dead space above/below when the figure is taller than the table's natural size. `fig_w`/`fig_h` are tuned per-cell-inch (not just a generic min-size heuristic) since they now directly determine the rendered cell aspect ratio.

### Printer

- `Printer` is a singleton — obtain the instance with `Printer.getInstance()`, never call the constructor directly.
- `set_logfile(path)` redirects all subsequent output to a file (appending). Set to `None` to stop logging.

### Caller

- `Caller.py` is a parallel job runner reading from a text file. It uses sentinel files (`.finished{n}`, `.error{n}`) for barrier synchronization across parallel workers.
- Lines containing only `---` act as barriers — workers wait until all prior jobs are complete before continuing past the barrier.
