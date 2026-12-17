from __future__ import annotations

from io import BytesIO
from pathlib import Path
from typing import Any

import matplotlib.pyplot as plt
import openpyxl
import pyomo.environ as pyo
from openpyxl.drawing.image import Image
from openpyxl.styles import Font, PatternFill
from openpyxl.utils import get_column_letter

from InOutModule.CaseStudy import CaseStudy


_EPSILON = 1e-6


def _value(component: Any, *indices: Any) -> float:
    return float(pyo.value(component[indices[0] if len(indices) == 1 else indices]))


def _as_bool(value: Any) -> bool:
    try:
        return bool(value) and str(value).strip().lower() not in {"0", "false", "no", "nan"}
    except (TypeError, ValueError):
        return False


def _weight(model: pyo.ConcreteModel, rp: Any, k: Any) -> float:
    return _value(model.pWeight_rp, rp) * _value(model.pWeight_k, k)


def _unit_scaling_factor(case_study: CaseStudy, attribute: str) -> float:
    if getattr(case_study, "do_not_scale_units", False):
        return 1.0
    scaling_factor = float(getattr(case_study, attribute, 1.0))
    if scaling_factor == 0:
        raise ValueError(f"{attribute} must be nonzero to convert report units")
    return scaling_factor


def _power_to_gw(value: float, case_study: CaseStudy) -> float:
    return value / (_unit_scaling_factor(case_study, "power_scaling_factor") * 1_000)


def _energy_to_gwh(value: float, case_study: CaseStudy) -> float:
    return value / (_unit_scaling_factor(case_study, "power_scaling_factor") * 1_000)


def _cost_to_million_eur(value: float, case_study: CaseStudy) -> float:
    return value / (_unit_scaling_factor(case_study, "cost_scaling_factor") * 1_000_000)


def _format_sheet(ws: openpyxl.worksheet.worksheet.Worksheet) -> None:
    for cell in ws[1]:
        cell.font = Font(bold=True, color="FFFFFF")
        cell.fill = PatternFill("solid", fgColor="1F4E78")
    for column in ws.columns:
        width = min(max(max(len(str(cell.value or "")) for cell in column) + 2, 12), 42)
        ws.column_dimensions[get_column_letter(column[0].column)].width = width


def _write_rows(ws, headers: list[str], rows: list[list[Any]]) -> None:
    ws.append(headers)
    for row in rows:
        ws.append(row)
    _format_sheet(ws)


def _asset_rows(
    model: pyo.ConcreteModel, cs: CaseStudy, has_solution: bool
) -> list[list[Any]]:
    rows = []
    for category, data_attribute, set_attribute in (
        ("Thermal generator", "dPower_ThermalGen", "thermalGenerators"),
        ("Renewable energy source", "dPower_VRES", "vresGenerators"),
        ("Storage unit", "dPower_Storage", "storageUnits"),
    ):
        data = getattr(cs, data_attribute, None)
        if data is None:
            continue
        asset_ids = set(getattr(model, set_attribute, data.index))
        for asset_id in data.index:
            if asset_id not in asset_ids:
                continue
            if all(hasattr(model, name) for name in ("pExisUnits", "pEnabInv", "pMaxInvest")):
                existing = _value(model.pExisUnits, asset_id)
                max_investment = _value(model.pMaxInvest, asset_id)
                investment_enabled = (
                    _value(model.pEnabInv, asset_id) > 0 and max_investment > 0
                )
            else:
                existing = data.loc[asset_id, "ExisUnits"] if "ExisUnits" in data.columns else None
                max_investment = data.loc[asset_id, "MaxInvest"] if "MaxInvest" in data.columns else None
                investment_enabled = (
                    _as_bool(data.loc[asset_id, "EnableInvest"])
                    and max_investment is not None
                    and max_investment > 0
                    if "EnableInvest" in data.columns
                    else False
                )
            invested = (
                _value(model.vGenInvest, asset_id)
                if has_solution and hasattr(model, "vGenInvest")
                else None
            )
            rows.append([
                category,
                str(asset_id),
                existing,
                investment_enabled,
                max_investment,
                invested,
                existing + invested if invested is not None else None,
            ])

    network = getattr(cs, "dPower_Network", None)
    if network is not None and "pEnableInvest" in network.columns:
        for line in network.index:
            investment_enabled = _as_bool(network.loc[line, "pEnableInvest"])
            invested = (
                _value(model.vLineInvest, *line)
                if has_solution and investment_enabled and hasattr(model, "vLineInvest")
                else None
            )
            rows.append([
                "Transmission line",
                " - ".join(map(str, line)),
                None,
                investment_enabled,
                None,
                invested,
                None,
            ])
    return rows


def _shift_data(
    model: pyo.ConcreteModel, case_study: CaseStudy
) -> tuple[list[list[Any]], dict[tuple[Any, Any, str], float]]:
    rows: list[list[Any]] = []
    totals: dict[tuple[Any, Any, str], float] = {}
    if not hasattr(model, "vDemandAnticipatedShift"):
        return rows, totals

    for direction, variable, allowed_pairs in (
        ("Anticipating", model.vDemandAnticipatedShift, model.A),
        ("Delaying", model.vDemandDelayedShift, model.D),
    ):
        for rp, source, destination in allowed_pairs:
            for bus in model.i:
                amount = _value(variable, rp, source, destination, bus)
                if amount <= _EPSILON:
                    continue
                source_weight = _weight(model, rp, source)
                destination_weight = _weight(model, rp, destination)
                cost = amount * (
                    _value(model.pCostAnticipated, rp, destination, bus)
                    * destination_weight
                    + _value(model.pCostDelayed, rp, source, bus)
                    * source_weight
                )
                weighted_amount = amount * destination_weight
                rows.append([
                    str(rp),
                    str(source),
                    str(destination),
                    str(bus),
                    direction,
                    _power_to_gw(amount, case_study),
                    _power_to_gw(weighted_amount, case_study),
                    _cost_to_million_eur(cost, case_study),
                ])
                key = (rp, source, direction)
                totals[key] = totals.get(key, 0.0) + amount

    return rows, totals


def _dsm_timestep_activity_rows(
    model: pyo.ConcreteModel, case_study: CaseStudy
) -> list[list[Any]] | None:
    component_names = (
        "vDemandAnticipated",
        "vDemandDelayed",
        "bAnticipate",
        "bDelay",
    )
    if not all(hasattr(model, name) for name in component_names):
        return None

    rows = []
    for rp in model.rp:
        for timestep in model.k:
            for bus in model.i:
                anticipated = _value(model.vDemandAnticipated, rp, timestep, bus)
                delayed = _value(model.vDemandDelayed, rp, timestep, bus)
                anticipate_active = _value(model.bAnticipate, rp, timestep, bus)
                delay_active = _value(model.bDelay, rp, timestep, bus)
                rows.append([
                    str(rp),
                    str(timestep),
                    str(bus),
                    _power_to_gw(anticipated, case_study),
                    _power_to_gw(delayed, case_study),
                    anticipate_active,
                    delay_active,
                    anticipate_active > _EPSILON and delay_active > _EPSILON,
                ])
    return rows


def _generator_label(case_study: CaseStudy, generator: Any) -> str:
    for data_attribute in ("dPower_ThermalGen", "dPower_VRES", "dPower_Storage"):
        data = getattr(case_study, data_attribute, None)
        if data is not None and generator in data.index:
            technology = data.loc[generator, "tec"] if "tec" in data.columns else None
            if technology is not None and str(technology).strip():
                return f"{technology} | {generator}"
    return str(generator)


def _generation_rows(
    model: pyo.ConcreteModel, case_study: CaseStudy, generators: list[Any]
) -> tuple[list[str], list[list[Any]]]:
    headers = ["Representative period", "Timestep", "Time label"]
    headers.extend(
        f"{_generator_label(case_study, generator)} (GW)"
        for generator in generators
    )
    headers.extend(["Original demand (GW)", "Demand with DSM (GW)"])
    intra_storage_units = (
        list(model.intraStorageUnits)
        if hasattr(model, "intraStorageUnits")
        and hasattr(model, "vStIntraRes")
        else []
    )
    headers.extend(
        f"{_generator_label(case_study, storage)} SoC (GWh)"
        for storage in intra_storage_units
    )
    rows = []
    for rp in model.rp:
        for k in model.k:
            original_demand = sum(
                _value(model.pDemandP, rp, k, bus)
                for bus in model.i
            )
            dsm_demand_component = (
                model.vDemand
                if hasattr(model, "vDemand")
                else model.pDemandP
            )
            dsm_demand = sum(
                _value(dsm_demand_component, rp, k, bus)
                for bus in model.i
            )
            storage_charge = 0.0
            if hasattr(model, "vConsump") and hasattr(model, "storageUnits"):
                storage_charge = sum(
                    _value(model.vConsump, rp, k, storage)
                    for storage in model.storageUnits
                )
            rows.append([
                str(rp),
                str(k),
                str(k),
                *[
                    _power_to_gw(_value(model.vGenP, rp, k, generator), case_study)
                    for generator in generators
                ],
                _power_to_gw(original_demand + storage_charge, case_study),
                _power_to_gw(dsm_demand + storage_charge, case_study),
                *[
                    _energy_to_gwh(
                        _value(model.vStIntraRes, rp, k, storage), case_study
                    )
                    for storage in intra_storage_units
                ],
            ])
    return headers, rows


def _used_generators(model: pyo.ConcreteModel) -> list[Any]:
    return [
        generator
        for generator in model.g
        if any(
            _value(model.vGenP, rp, k, generator) > _EPSILON
            for rp in model.rp
            for k in model.k
        )
    ]


def _pns_rows(model: pyo.ConcreteModel, case_study: CaseStudy) -> list[list[Any]]:
    rows = []
    for rp in model.rp:
        for k in model.k:
            for bus in model.i:
                amount = _value(model.vPNS, rp, k, bus)
                if amount > _EPSILON:
                    rows.append([
                        str(rp),
                        str(k),
                        str(bus),
                        _power_to_gw(amount, case_study),
                        _weight(model, rp, k),
                    ])
    return rows


def _shift_plot_points(
    generation_headers: list[str],
    generation_data: list[list[Any]],
    shift_rows: list[list[Any]],
    direction: str,
) -> list[tuple[float, float, float]]:
    demand_index = generation_headers.index("Demand with DSM (GW)")
    generator_count = generation_headers.index("Original demand (GW)") - 3
    row_positions = {
        (str(row[0]), str(row[1])): position
        for position, row in enumerate(generation_data)
    }
    shift_groups: dict[tuple[str, str], list[list[Any]]] = {}
    for shift_row in shift_rows:
        if shift_row[4] == direction:
            group_key = (shift_row[0], shift_row[1])
            shift_groups.setdefault(group_key, []).append(shift_row)

    demand = [row[demand_index] for row in generation_data]
    demand_range = max(demand) - min(demand)
    generation_max = max(
        sum(row[3 : 3 + generator_count]) for row in generation_data
    )
    vertical_range = max(demand_range, generation_max, 1.0)
    side = 1 if direction == "Anticipating" else -1
    points = []
    for key, events in shift_groups.items():
        position = row_positions.get(key)
        if position is None:
            continue
        events.sort(key=lambda row: (row[2], row[3]))
        event_count = len(events)
        horizontal_step = min(0.7 / max(event_count - 1, 1), 0.12)
        vertical_step = min(vertical_range * 0.012, vertical_range * 0.12 / event_count)
        for event_index, event in enumerate(events):
            horizontal_offset = (
                event_index - (event_count - 1) / 2
            ) * horizontal_step
            vertical_offset = side * vertical_step * (event_index + 1)
            points.append((
                position + horizontal_offset,
                demand[position] + vertical_offset,
                event[5],
            ))
    return points


def _generation_plot_image(
    generation_headers: list[str],
    generation_data: list[list[Any]],
    shift_rows: list[list[Any]],
    representative_period: str,
) -> BytesIO:
    original_demand_index = generation_headers.index("Original demand (GW)")
    generator_count = original_demand_index - 3
    labels = [str(row[2]) for row in generation_data]
    positions = list(range(len(labels)))

    figure, axis = plt.subplots(figsize=(13, 5.5))
    generation_series = [
        [row[3 + generator_index] for row in generation_data]
        for generator_index in range(generator_count)
    ]
    if generation_series:
        axis.stackplot(
            positions,
            *generation_series,
            labels=generation_headers[3 : 3 + generator_count],
        )

    original_demand = [row[original_demand_index] for row in generation_data]
    dsm_demand_index = generation_headers.index("Demand with DSM (GW)")
    demand = [row[dsm_demand_index] for row in generation_data]
    axis.plot(
        positions,
        demand,
        label="Demand with DSM",
        color="black",
        linewidth=2.5,
    )
    axis.plot(
        positions,
        original_demand,
        label="Original demand",
        color="#7030A0",
        linestyle="--",
        linewidth=2,
    )

    storage_soc_headers = generation_headers[dsm_demand_index + 1 :]
    if storage_soc_headers:
        soc_axis = axis.twinx()
        for column_index, header in enumerate(
            storage_soc_headers, start=dsm_demand_index + 1
        ):
            soc_axis.plot(
                positions,
                [row[column_index] for row in generation_data],
                label=header.removesuffix(" (GWh)"),
                marker=".",
                linewidth=1.5,
            )
        soc_axis.set_ylabel("State of charge (GWh)")
        axes = [axis, soc_axis]
    else:
        axes = [axis]

    shift_markers = (
        ("Anticipating", "^", "#0070C0"),
        ("Delaying", "v", "#ED7D31"),
    )
    maximum_shift = max((row[5] for row in shift_rows), default=0.0)
    for direction, marker, color in shift_markers:
        events = _shift_plot_points(
            generation_headers, generation_data, shift_rows, direction
        )
        event_positions = [point[0] for point in events]
        event_demands = [point[1] for point in events]
        marker_sizes = [
            40 + 80 * amount / maximum_shift if maximum_shift > 0 else 40
            for _, _, amount in events
        ]
        if event_positions:
            axis.scatter(
                event_positions,
                event_demands,
                s=marker_sizes,
                marker=marker,
                color=color,
                edgecolors="white",
                linewidths=0.7,
                label=f"Demand {direction.lower()} ({len(event_positions)} events)",
                zorder=5,
            )
    axis.set_title(
        f"Generation, demand, and storage state: {representative_period}"
    )
    axis.set_xlabel("Timestep")
    axis.set_ylabel("Power (GW)")
    if shift_rows:
        axis.text(
            0.01,
            0.99,
            "DSM markers show source timesteps; offset markers indicate coincident events.",
            transform=axis.transAxes,
            va="top",
            fontsize=8,
            color="#444444",
        )
    axis.grid(True, axis="y", alpha=0.3)
    axis.set_xlim(
        positions[0],
        positions[-1] if len(positions) > 1 else positions[0] + 1,
    )
    tick_step = max(1, len(positions) // 24)
    tick_positions = positions[::tick_step]
    axis.set_xticks(tick_positions)
    axis.set_xticklabels(
        [labels[position] for position in tick_positions],
        rotation=45,
        ha="right",
    )
    handles = []
    legend_labels = []
    for plot_axis in axes:
        axis_handles, axis_labels = plot_axis.get_legend_handles_labels()
        handles.extend(axis_handles)
        legend_labels.extend(axis_labels)
    axis.legend(
        handles,
        legend_labels,
        loc="upper left",
        bbox_to_anchor=(1.01, 1),
        borderaxespad=0,
    )
    figure.tight_layout()

    image_buffer = BytesIO()
    figure.savefig(image_buffer, format="png", dpi=120, bbox_inches="tight")
    plt.close(figure)
    image_buffer.seek(0)
    return image_buffer


def _inter_storage_plot_image(
    model: pyo.ConcreteModel, case_study: CaseStudy
) -> BytesIO | None:
    if not (
        hasattr(model, "vStInterRes")
        and hasattr(model, "interStorageUnits")
        and hasattr(model, "movingWindowP")
        and len(model.interStorageUnits)
    ):
        return None

    periods = list(model.movingWindowP.ordered_data())
    figure, axis = plt.subplots(figsize=(13, 5.5))
    positions = list(range(len(periods)))
    for storage in model.interStorageUnits:
        axis.plot(
            positions,
            [
                _energy_to_gwh(
                    _value(model.vStInterRes, period, storage), case_study
                )
                for period in periods
            ],
            marker="o",
            label=_generator_label(case_study, storage),
        )
    axis.set_title("Long-duration storage state of charge by period window")
    axis.set_xlabel("Model period window")
    axis.set_ylabel("State of charge (GWh)")
    axis.set_xticks(positions)
    axis.set_xticklabels(
        [str(period) for period in periods], rotation=45, ha="right"
    )
    axis.grid(True, axis="y", alpha=0.3)
    axis.legend(loc="upper left", bbox_to_anchor=(1.01, 1), borderaxespad=0)
    figure.tight_layout()

    image_buffer = BytesIO()
    figure.savefig(image_buffer, format="png", dpi=120, bbox_inches="tight")
    plt.close(figure)
    image_buffer.seek(0)
    return image_buffer


def write_case_report(
    model: pyo.ConcreteModel,
    case_study: CaseStudy,
    timings: dict[str, float],
    objective_value: float | None,
    termination_condition: Any,
    output_path: str | Path = "case_report.xlsx",
) -> Path:
    """Write a case summary, solution details, and generation/DSM chart to Excel."""
    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    is_optimal = termination_condition == pyo.TerminationCondition.optimal
    dsm_enabled = _as_bool(case_study.dPower_Parameters.get("pEnableDSM", False))

    solution_data_available = is_optimal and all(
        hasattr(model, name)
        for name in ("rp", "k", "i", "g", "pWeight_rp", "pWeight_k", "vGenP", "vPNS")
    )
    asset_rows = _asset_rows(model, case_study, solution_data_available)
    shift_rows, shift_totals = (
        _shift_data(model, case_study)
        if solution_data_available and dsm_enabled
        else ([], {})
    )
    dsm_activity_rows = (
        _dsm_timestep_activity_rows(model, case_study)
        if solution_data_available and dsm_enabled
        else None
    )
    generation_generators = (
        _used_generators(model) if solution_data_available else []
    )
    generation_headers, generation_data = (
        _generation_rows(model, case_study, generation_generators)
        if solution_data_available
        else ([], [])
    )
    pns_data = _pns_rows(model, case_study) if solution_data_available else []

    existing_counts = {
        category: sum(
            1 for row in asset_rows
            if row[0] == category and row[2] is not None and row[2] > 0
        )
        for category in ("Thermal generator", "Renewable energy source", "Storage unit")
    }
    investment_possible = any(
        row[3] and (row[4] is None or row[4] > 0)
        for row in asset_rows
    )
    network = getattr(case_study, "dPower_Network", None)
    if network is not None and "pEnableInvest" in network.columns:
        investment_possible |= any(_as_bool(item) for item in network["pEnableInvest"])
    line_types = set(network["pTecRepr"].dropna().astype(str)) if network is not None and "pTecRepr" in network else set()
    bus_info = getattr(case_study, "dPower_BusInfo", None)
    bus_count = len(list(model.i)) if hasattr(model, "i") else (
        len(bus_info.index) if bus_info is not None else 0
    )
    network_type = (
        "Single Node" if line_types and line_types == {"SN"}
        else "Single Node" if not line_types and bus_count <= 1
        else "Network"
    )

    anticipated_total = sum(
        row[6] for row in shift_rows if row[4] == "Anticipating"
    )
    delayed_total = sum(row[6] for row in shift_rows if row[4] == "Delaying")
    anticipated_shift_amount = sum(
        row[5] for row in shift_rows if row[4] == "Anticipating"
    )
    delayed_shift_amount = sum(
        row[5] for row in shift_rows if row[4] == "Delaying"
    )
    shift_cost_total = sum(row[7] for row in shift_rows)
    active_shift_types_by_source = {
        direction: {
            (str(rp), str(source))
            for (rp, source, shift_direction), amount in shift_totals.items()
            if shift_direction == direction and amount > _EPSILON
        }
        for direction in ("Anticipating", "Delaying")
    }
    source_slots_with_both_shift_types = (
        active_shift_types_by_source["Anticipating"]
        & active_shift_types_by_source["Delaying"]
    )
    source_slots_with_both_shift_types_count = len(
        source_slots_with_both_shift_types
    )
    source_hours_with_both_shift_types = "; ".join(
        f"{rp} | {source}"
        for rp, source in sorted(source_slots_with_both_shift_types)
    )
    for row in shift_rows:
        row.append((row[0], row[1]) in source_slots_with_both_shift_types)
    dsm_overlap_rows = [
        row for row in (dsm_activity_rows or []) if row[-1]
    ]
    tau = 0
    if solution_data_available and dsm_enabled and (hasattr(model, "A") or hasattr(model, "D")):
        positions = {timestep: index for index, timestep in enumerate(model.k)}
        n_timesteps = len(positions)
        distances = []
        if n_timesteps:
            for _, source, destination in getattr(model, "A", []):
                distances.append((positions[source] - positions[destination]) % n_timesteps)
            for _, source, destination in getattr(model, "D", []):
                distances.append((positions[destination] - positions[source]) % n_timesteps)
        tau = max(distances, default=0)

    pns_total = sum(row[3] * row[4] for row in pns_data)
    storage_dispatch = False
    storage_enabled = _as_bool(case_study.dPower_Parameters.get("pEnableStorage", False))
    if solution_data_available and storage_enabled and hasattr(model, "storageUnits") and hasattr(model, "vConsump"):
        storage_dispatch = any(
            _value(model.vGenP, rp, k, unit) > _EPSILON
            or _value(model.vConsump, rp, k, unit) > _EPSILON
            for rp in model.rp
            for k in model.k
            for unit in model.storageUnits
        )

    summary = [
        ["Case study directory", str(case_study.data_folder)],
        ["Case structure", network_type],
        ["Problem type", "Investment" if investment_possible else "Operation"],
        ["DSM enabled", dsm_enabled],
        ["DSM shifting time Tau (timesteps)", tau if dsm_enabled else None],
        ["Storage modeling enabled", _as_bool(case_study.dPower_Parameters.get("pEnableStorage", False))],
        ["Storage dispatch occurs", storage_dispatch],
        ["Existing thermal generators", existing_counts["Thermal generator"] > 0],
        ["Thermal generator investment possible", any(row[0] == "Thermal generator" and row[3] for row in asset_rows)],
        ["Existing renewable energy sources", existing_counts["Renewable energy source"] > 0],
        ["Renewable energy investment possible", any(row[0] == "Renewable energy source" and row[3] for row in asset_rows)],
        ["Existing storage units", existing_counts["Storage unit"] > 0],
        ["Storage investment possible", any(row[0] == "Storage unit" and row[3] for row in asset_rows)],
        ["Solver termination", str(termination_condition)],
        ["Detailed solution data available", solution_data_available],
        [
            "Optimal solution value (Million €)",
            _cost_to_million_eur(objective_value, case_study)
            if is_optimal and objective_value is not None
            else None,
        ],
        ["Model building time (seconds)", timings.get("model_building")],
        ["Model solving time (seconds)", timings.get("model_solving")],
        ["Weighted non-supplied energy (GWh)", pns_total],
        ["Non-supplied power records (RP/timestep/bus)", len(pns_data)],
        ["Anticipated shift amount (GW)", anticipated_shift_amount],
        ["Delayed shift amount (GW)", delayed_shift_amount],
        ["Anticipated shifted energy (GWh)", anticipated_total],
        ["Delayed shifted energy (GWh)", delayed_total],
        ["Anticipated shift events", sum(1 for row in shift_rows if row[4] == "Anticipating")],
        ["Delayed shift events", sum(1 for row in shift_rows if row[4] == "Delaying")],
        ["Source timesteps with both shift types", source_slots_with_both_shift_types_count],
        ["Source hours with both shift types (RP | timestep)", source_hours_with_both_shift_types],
        [
            "Bus-timestep records with both binary variables active",
            len(dsm_overlap_rows) if dsm_activity_rows is not None else None,
        ],
        [
            "Binary-variable overlaps (RP | timestep | bus)",
            "; ".join(
                f"{row[0]} | {row[1]} | {row[2]}"
                for row in dsm_overlap_rows
            )
            if dsm_activity_rows is not None
            else None,
        ],
        ["Total DSM shifting cost (Million €)", shift_cost_total],
        ["Storage asset records", len(getattr(case_study, "dPower_Storage", []))],
        ["Thermal generator asset records", len(getattr(case_study, "dPower_ThermalGen", []))],
        ["Renewable energy source asset records", len(getattr(case_study, "dPower_VRES", []))],
    ]

    workbook = openpyxl.Workbook()
    summary_sheet = workbook.active
    summary_sheet.title = "Summary"
    _write_rows(summary_sheet, ["Item", "Value"], summary)

    assets_sheet = workbook.create_sheet("Assets and investments")
    _write_rows(
        assets_sheet,
        ["Asset category", "Asset", "Existing units", "Investment enabled", "Maximum investment", "Invested units", "Installed units"],
        asset_rows,
    )

    shifts_sheet = workbook.create_sheet("DSM shifts")
    _write_rows(
        shifts_sheet,
        ["Representative period", "Source timestep", "Destination timestep", "Bus", "Direction", "Shift amount (GW)", "Weighted shifted energy (GWh)", "Weighted cost (Million €)", "Both shift types from source timestep"],
        shift_rows,
    )

    if dsm_activity_rows is not None:
        dsm_activity_sheet = workbook.create_sheet("DSM timestep activity")
        _write_rows(
            dsm_activity_sheet,
            [
                "Representative period",
                "Timestep",
                "Bus",
                "Anticipated/inflow d+ (GW)",
                "Delayed/outflow d- (GW)",
                "bAnticipate",
                "bDelay",
                "Both binary variables active",
            ],
            dsm_activity_rows,
        )

    pns_sheet = workbook.create_sheet("Non-supplied power")
    _write_rows(
        pns_sheet,
        ["Representative period", "Timestep", "Bus", "Non-supplied power (GW)", "Time weight (hours)"],
        pns_data,
    )

    generation_sheet = workbook.create_sheet("Generation data")
    _write_rows(
        generation_sheet,
        generation_headers or ["Representative period", "Timestep", "Time label"],
        generation_data,
    )

    chart_sheet = workbook.create_sheet("Generation chart")
    chart_sheet.sheet_view.showGridLines = False
    if generation_data:
        anchor_row = 1
        representative_periods = list(
            dict.fromkeys(row[0] for row in generation_data)
        )
        for representative_period in representative_periods:
            period_data = [
                row for row in generation_data if row[0] == representative_period
            ]
            period_shifts = [
                row for row in shift_rows if row[0] == representative_period
            ]
            image_buffer = _generation_plot_image(
                generation_headers,
                period_data,
                period_shifts,
                representative_period,
            )
            image = Image(image_buffer)
            chart_sheet.add_image(image, f"A{anchor_row}")
            anchor_row += (image.height + 19) // 20 + 3
    else:
        chart_sheet["A1"] = "No solved generation data is available for a plot."

    inter_storage_image = (
        _inter_storage_plot_image(model, case_study)
        if solution_data_available
        else None
    )
    if inter_storage_image is not None:
        storage_state_sheet = workbook.create_sheet("Storage state")
        storage_state_sheet.sheet_view.showGridLines = False
        storage_state_sheet.add_image(Image(inter_storage_image), "A1")

    workbook.save(output_path)
    return output_path
