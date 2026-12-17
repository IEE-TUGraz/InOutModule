from __future__ import annotations

import os
import platform
import socket
import sqlite3
from typing import TYPE_CHECKING

import pandas as pd
import pyomo.core.base.set
import pyomo.environ as pyo
from InOutModule.printer import Printer

if TYPE_CHECKING:
    from LEGO.LEGO import LEGO

printer = Printer.getInstance()


def model_to_sqlite(model: pyo.base.ConcreteModel, filename: str, save_constraints: bool = False) -> None:
    """
    Save the model to an SQLite database.
    Automatically includes objective decomposition and dual values.

    :param model: Pyomo model to save
    :param filename: Path to the SQLite database file
    :param save_constraints: Also save all constraints and expressions (see add_constraints_to_sqlite), can be slow and large for big models
    :return: None
    """

    if os.path.dirname(filename) != "":
        os.makedirs(os.path.dirname(filename), exist_ok=True)

    if os.path.exists(filename):
        printer.warning(f"Overwriting existing SQLite database at '{filename}'")
        os.remove(filename)

    cnx = sqlite3.connect(filename)

    for o in model.component_objects():
        match type(o):
            case pyomo.core.base.set.OrderedScalarSet:
                df = pd.DataFrame(o.data())
            case pyomo.core.base.var.IndexedVar | pyomo.core.base.param.IndexedParam | pyomo.core.base.param.ScalarParam:
                indices = [str(i) for i in o.index_set().subsets()]
                df = pd.DataFrame(pd.Series(o.extract_values()), columns=['values'])
                if len(indices) == len(df.index.names):
                    if len(indices) > 1:
                        df = df.reset_index().rename(columns={f"level_{i}": b for i, b in enumerate(indices)})
                    else:
                        df = df.reset_index().rename(columns={"index": indices[0]})
                    df = df.set_index(indices)
            case pyomo.core.base.objective.ScalarObjective:
                df = pd.DataFrame([pyo.value(o)], columns=['values'])
            case pyomo.core.base.constraint.ConstraintList | pyomo.core.base.constraint.IndexedConstraint | pyomo.core.base.expression.IndexedExpression:  # Saved by add_constraints_to_sqlite (if requested)
                continue
            case pyomo.core.base.suffix.Suffix:
                if str(o) in ["_relaxed_integer_vars", "dual"]:
                    continue  # Not saved on purpose
                else:
                    printer.warning(f"Pyomo-Type {type(o)} not implemented, {o.name} will not be saved to SQLite")
                    continue
            case _:
                printer.warning(f"Pyomo-Type {type(o)} not implemented, {o.name} will not be saved to SQLite")
                continue
        df.to_sql(o.name, cnx, if_exists='replace')
        cnx.commit()
    cnx.close()

    # Automatically add objective decomposition and dual values
    add_objective_decomposition_to_sqlite(filename, model)
    add_dual_values_to_sqlite(filename, model)
    if save_constraints:
        add_constraints_to_sqlite(filename, model)


def process_memory_gb() -> tuple[float | None, float | None]:
    """(current RSS, peak RSS) of this process in GB. Peak is the lifetime high-water mark of the process."""
    rss = peak = None
    try:
        import psutil
        mem = psutil.Process().memory_info()
        rss = mem.rss / 1024 ** 3
        if getattr(mem, 'peak_wset', None) is not None:  # Windows
            peak = mem.peak_wset / 1024 ** 3
    except Exception:
        pass
    if peak is None:
        try:
            import resource  # Linux: ru_maxrss in kB
            peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024 ** 2
        except Exception:
            pass
    return rss, peak


def _cpu_model() -> str | None:
    """CPU model name as the OS reports it (e.g. '13th Gen Intel(R) Core(TM) i9-13900')."""
    try:
        if platform.system() == 'Windows':
            import winreg
            with winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE, r'HARDWARE\DESCRIPTION\System\CentralProcessor\0') as key:
                return str(winreg.QueryValueEx(key, 'ProcessorNameString')[0]).strip()
        if platform.system() == 'Linux':
            with open('/proc/cpuinfo') as f:
                for line in f:
                    if line.startswith('model name'):
                        return line.split(':', 1)[1].strip()
    except Exception:
        pass
    return platform.processor() or None


def machine_info() -> dict:
    """Host, CPU model and core counts of the machine running this process (missing values omitted).
    `cpus_available` is the process's CPU affinity - under Slurm the cores of the allocation, not of the node."""
    info = {'host': socket.gethostname(), 'cpu_model': _cpu_model()}
    try:
        import psutil
        info['cpu_physical_cores'] = psutil.cpu_count(logical=False)
        info['cpu_logical_cores'] = psutil.cpu_count(logical=True)
        info['cpus_available'] = len(psutil.Process().cpu_affinity())
    except Exception:
        info.setdefault('cpu_logical_cores', os.cpu_count())
        if hasattr(os, 'sched_getaffinity'):  # Linux
            info['cpus_available'] = len(os.sched_getaffinity(0))
    return {k: v for k, v in info.items() if v is not None}


def add_solver_statistics_to_sqlite(filename: str, lego: LEGO) -> None:
    """
    Add solver statistics to an existing SQLite database, reading from a LEGO instance.
    :param filename: Path to the SQLite database file
    :param lego: Solved LEGO instance (reads lego.results, lego.work_units, lego.mip_gap)
    :return: None
    """
    results = lego.results
    work_units = lego.work_units
    mip_gap = lego.mip_gap

    cnx = sqlite3.connect(filename)

    # Extract solver statistics
    stats = {}

    try:
        # Add work units if provided
        if work_units is not None:
            stats['work_units'] = float(work_units)

        # Get basic solver info from solver[0]
        if hasattr(results, 'solver') and len(results.solver) > 0:
            solver_info = results.solver[0]

            # Status and termination
            if hasattr(solver_info, 'status'):
                stats['solver_status'] = str(solver_info.status)
            if hasattr(solver_info, 'termination_condition'):
                stats['termination_condition'] = str(solver_info.termination_condition)
            if hasattr(solver_info, 'time'):
                try:
                    time_val = solver_info.time
                    if time_val is not None and str(type(time_val)) != "<class 'pyomo.opt.results.container.UndefinedData'>":
                        stats['solver_time'] = float(time_val)
                except Exception:
                    pass

        # Get problem statistics
        if hasattr(results, 'problem'):
            problem = results.problem
            for attr in [
                'lower_bound', 'upper_bound', 'number_of_constraints',
                'number_of_variables', 'number_of_nonzeros',
            ]:
                if hasattr(problem, attr):
                    value = getattr(problem, attr)
                    if value is not None:
                        stats[attr] = float(value) if isinstance(value, (int, float)) else str(value)

        # MIP gap
        if mip_gap is not None:
            stats['mip_gap'] = float(mip_gap)
        else:
            # Try to derive from bounds as fallback
            lb = stats.get('lower_bound')
            ub = stats.get('upper_bound')
            if lb is not None and ub is not None and isinstance(lb, float) and isinstance(ub, float) and ub != 0:
                derived_gap = abs(ub - lb) / abs(ub)
                if derived_gap > 1e-10:
                    stats['mip_gap'] = derived_gap
                    printer.information(f"MIP gap derived from bounds: {derived_gap:.6f}")
                else:
                    printer.information("MIP gap not stored: bounds are equal (LP or MIP solved to optimality)")
            else:
                printer.information("MIP gap not available: not provided and bounds not found in results")

        # Machine and resources of the solve (work units / solver times are only comparable on the same CPU and threads)
        stats.update(machine_info())
        solver_attributes = getattr(lego, 'solver_attributes', {}) or {}
        threads = solver_attributes.get('Threads')
        if threads is not None:  # Gurobi's Threads parameter, 0 (automatic) = all logical cores
            stats['threads'] = int(threads) if threads > 0 else stats.get('cpu_logical_cores')
        if solver_attributes.get('MaxMemUsed') is not None:
            stats['solver_max_mem_gb'] = float(solver_attributes['MaxMemUsed'])
        stats['process_peak_rss_gb'] = process_memory_gb()[1]
        stats = {k: v for k, v in stats.items() if v is not None}

        # Create a DataFrame with solver statistics
        if stats:
            df = pd.DataFrame([stats])
            df.to_sql('solver_statistics', cnx, if_exists='replace', index=False)
            cnx.commit()
            work_units_str = f"{stats['work_units']:.2f}" if 'work_units' in stats else 'N/A'
            mip_gap_str = f"{stats['mip_gap']:.6f}" if 'mip_gap' in stats else 'N/A'
            printer.information(f"Added solver statistics to SQLite database (work_units: {work_units_str}, mip_gap: {mip_gap_str})")
        else:
            printer.warning("No solver statistics found in results object")

    except Exception as e:
        printer.error(f"Failed to add solver statistics: {e}")
        import traceback
        traceback.print_exc()
    finally:
        cnx.close()


def add_run_parameters_to_sqlite(filename: str, **parameters) -> None:
    """
    Add run parameters to an existing SQLite database.
    Creates a table 'run_parameters' with parameter names and values.

    :param filename: Path to the SQLite database file
    :param parameters: Keyword arguments containing parameter names and values
    :return: None

    Example:
        add_run_parameters_to_sqlite('model.sqlite',
                                     zoi='R1',
                                     dc_buffer=2,
                                     tp_buffer=1,
                                     scale_demand=1.3,
                                     scale_pmax=1.0)
    """
    cnx = sqlite3.connect(filename)

    try:
        # Convert parameters to DataFrame
        params = {}
        for key, value in parameters.items():
            # Convert None to string 'None' for storage
            if value is None:
                params[key] = 'None'
            elif isinstance(value, (int, float)):
                params[key] = float(value)
            else:
                params[key] = str(value)

        if params:
            df = pd.DataFrame([params])
            df.to_sql('run_parameters', cnx, if_exists='replace', index=False)
            cnx.commit()
            printer.information(f"Added run parameters to SQLite database: {', '.join([f'{k}={v}' for k, v in params.items()])}")
        else:
            printer.warning("No run parameters provided")

    except Exception as e:
        printer.error(f"Failed to add run parameters: {e}")
        import traceback
        traceback.print_exc()
    finally:
        cnx.close()


def add_objective_decomposition_to_sqlite(filename: str, model: pyo.ConcreteModel) -> None:
    """
    Add objective function decomposition to SQLite database.
    This enables recalculation of ZOI objectives without the full model.

    The objective is decomposed into:
    - objective_constant: Single row with the constant term
    - objective_terms: Variable names, indices, and their coefficients

    :param filename: Path to the SQLite database file
    :param model: Pyomo model with objective
    :return: None
    """
    from pyomo.repn import generate_standard_repn

    cnx = sqlite3.connect(filename)

    try:
        # Decompose objective into linear representation
        repn = generate_standard_repn(model.objective.expr, quadratic=False)

        # Store objective decomposition as separate tables
        # 1. Constant term
        df_constant = pd.DataFrame([{'constant': repn.constant if repn.constant else 0.0}])
        df_constant.to_sql('objective_constant', cnx, if_exists='replace', index=False)

        # 2. Variable names, indices, and coefficients
        var_names = [var.parent_component().name for var in repn.linear_vars]
        var_indices = [str(var.index()) for var in repn.linear_vars]
        coefs = list(repn.linear_coefs)
        var_values = [pyo.value(var) for var in repn.linear_vars]
        var_times_coefficient = [var_value * coef for var_value, coef in zip(var_values, coefs)]
        df_terms = pd.DataFrame({
            'var_name': var_names,
            'var_index': var_indices,
            'coefficient': coefs,
            'var_value': var_values,
            'var_times_coefficient': var_times_coefficient,
        })
        df_terms.to_sql('objective_terms', cnx, if_exists='replace', index=False)

        cnx.commit()
        printer.information(f"Added objective decomposition to SQLite ({len(var_indices)} terms)")

    except Exception as e:
        printer.error(f"Failed to add objective decomposition: {e}")
        import traceback
        traceback.print_exc()
    finally:
        cnx.close()


def _terms_to_string(expr) -> str:
    """Readable sum of an expression's terms, e.g. 'vGenP[rp01,k0001,g1] - 0.9*vConsump[rp01,k0001,g1] + 5'."""
    from pyomo.repn import generate_standard_repn

    repn = generate_standard_repn(expr, quadratic=False)
    if not repn.is_linear():
        return str(expr)  # E.g. SOCP constraints

    terms = [(coef, var.name) for coef, var in zip(repn.linear_coefs, repn.linear_vars)]
    if repn.constant != 0 or not terms:
        terms.append((repn.constant, None))

    result = ""
    for coef, name in terms:
        if result:
            result += " - " if coef < 0 else " + "
        elif coef < 0:
            result += "-"
        if name is None:
            result += f"{abs(coef):.10g}"
        else:
            result += name if abs(coef) == 1 else f"{abs(coef):.10g}*{name}"
    return result


def add_constraints_to_sqlite(filename: str, model: pyo.ConcreteModel) -> None:
    """
    Add all active constraints and all named expressions to SQLite database (table 'constraints', one row per index).

    Columns:
    - constr_name, constr_index: Name of the constraint/expression and its index
    - lb, ub: Bounds (NULL if unbounded, always NULL for expressions)
    - value: Value of the terms at the current solution (NULL if a variable has no value)
    - terms: The terms as a string. Pyomo moves all variables to one side, so lb <= terms <= ub.
             Fixed variables are included in the constant.

    :param filename: Path to the SQLite database file
    :param model: Pyomo model
    :return: None
    """
    cnx = sqlite3.connect(filename)

    try:
        rows = []
        for data in model.component_data_objects((pyo.Constraint, pyo.Expression), active=True):
            is_constraint = data.ctype is pyo.Constraint
            expr = data.body if is_constraint else data.expr
            if expr is None:  # Expression without content
                continue
            rows.append((
                data.parent_component().name,
                str(data.index()),
                data.lb if is_constraint else None,
                data.ub if is_constraint else None,
                pyo.value(expr, exception=False),
                _terms_to_string(expr),
            ))

        df = pd.DataFrame(rows, columns=['constr_name', 'constr_index', 'lb', 'ub', 'value', 'terms'])
        df = df.astype({'lb': float, 'ub': float, 'value': float})
        df.to_sql('constraints', cnx, if_exists='replace', index=False)

        cnx.commit()
        printer.information(f"Added constraints and expressions to SQLite ({len(df)} rows)")

    except Exception as e:
        printer.error(f"Failed to add constraints: {e}")
        import traceback
        traceback.print_exc()
    finally:
        cnx.close()


def add_dual_values_to_sqlite(filename: str, model: pyo.ConcreteModel) -> None:
    """
    Add dual values (shadow prices) from model constraints to SQLite database.

    Dual values are stored in tables named 'dual_<constraint_name>' with:
    - Index columns for the constraint
    - 'dual_value' column containing the dual/shadow price

    :param filename: Path to the SQLite database file
    :param model: Solved Pyomo model with dual suffix
    :return: None
    """
    cnx = sqlite3.connect(filename)

    try:
        if not hasattr(model, 'dual'):
            printer.warning("Model does not have dual suffix - no dual values to save")
            return

        total_duals = 0
        total_constraints = 0

        # Iterate through all constraints and save their dual values
        for constraint in model.component_objects(pyo.Constraint, active=True):
            constraint_name = constraint.name
            dual_data = []

            # Get dual values for this constraint
            for index in constraint:
                try:
                    dual_value = model.dual[constraint[index]]
                    if dual_value is not None:
                        # Store index and dual value
                        if isinstance(index, tuple):
                            # Multi-indexed constraint
                            row_data = {str(i): val for i, val in enumerate(index)}
                            row_data['dual_value'] = float(dual_value)
                        else:
                            # Single-indexed or scalar constraint
                            row_data = {'0': index, 'dual_value': float(dual_value)}
                        dual_data.append(row_data)
                        total_duals += 1
                except (KeyError, AttributeError):
                    # Dual value not available for this constraint
                    pass

            total_constraints += 1

            # Save to database if we have dual values for this constraint
            if dual_data:
                df = pd.DataFrame(dual_data)
                table_name = f'dual_{constraint_name}'
                df.to_sql(table_name, cnx, if_exists='replace', index=False)

        cnx.commit()

        if total_duals > 0:
            printer.information(f"Added dual values to SQLite ({total_duals} duals from {total_constraints} constraints)")
        else:
            printer.warning(f"No dual values found in model (checked {total_constraints} constraints)")

    except Exception as e:
        printer.error(f"Failed to add dual values: {e}")
        import traceback
        traceback.print_exc()
    finally:
        cnx.close()
