import argparse
import json
import math
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.preprocessing import MinMaxScaler


METRIC_COLUMNS = [
    "cpu_usage_system",
    "cpu_usage_total",
    "cpu_usage_user",
    "memory_usage",
    "memory_working_set",
    "rx_bytes",
    "tx_bytes",
]

DATASETS = {
    "trainticket": {
        "prefix": "TT",
        "data_root": Path("anomaly_scoring/trainticket/TT Dataset/data"),
        "score_file": Path("anomaly_scoring/result/rnvp_trainticket_score.csv"),
        "output_file": Path(
            "anomaly_scoring/result/trainticket_spearman_correlation_result.csv"
        ),
    },
    "sn": {
        "prefix": "SN",
        "data_root": Path("anomaly_scoring/sn/SN Dataset/data"),
        "score_file": Path("anomaly_scoring/result/rnvp_sn_score.csv"),
        "output_file": Path("anomaly_scoring/result/sn_spearman_correlation_result.csv"),
    },
}


def parse_args():
    parser = argparse.ArgumentParser(
        description="Rank root-cause metrics by correlation with VAE anomaly scores."
    )
    parser.add_argument(
        "--dataset",
        choices=sorted(DATASETS),
        default="trainticket",
        help="Dataset preset used for default paths.",
    )
    parser.add_argument("--data-root", type=Path, help="Dataset data directory.")
    parser.add_argument("--score-file", type=Path, help="VAE score CSV file.")
    parser.add_argument("--output-file", type=Path, help="Output correlation CSV file.")
    parser.add_argument(
        "--method",
        choices=["spearman", "kendall", "pearson"],
        default="spearman",
        help="Correlation method.",
    )
    parser.add_argument(
        "--score-transform",
        choices=["neg", "clip", "raw"],
        default="neg",
    )
    parser.add_argument(
        "--align",
        choices=["asof", "inner"],
        default="asof",
    )
    return parser.parse_args()


def dataset_config(args):
    config = dict(DATASETS[args.dataset])
    if args.data_root:
        config["data_root"] = args.data_root
    if args.score_file:
        config["score_file"] = args.score_file
    if args.output_file:
        config["output_file"] = args.output_file
    return config


def load_score_file(path, score_transform="neg"):
    if not path.exists():
        raise FileNotFoundError(
            "Score file not found: {}. Run anomaly_scoring/vae/run.sh first "
            "or pass --score-file.".format(path)
        )

    df = pd.read_csv(path)
    if "timestamp" not in df.columns:
        if "id" not in df.columns:
            raise ValueError("Score file must contain either 'timestamp' or 'id'.")
        df = df.rename(columns={"id": "timestamp"})
    if "score" not in df.columns:
        raise ValueError("Score file must contain a 'score' column.")

    df = df[["timestamp", "score"]].copy()
    df["timestamp"] = pd.to_numeric(df["timestamp"], errors="coerce")
    df["score"] = pd.to_numeric(df["score"], errors="coerce")
    df = df.dropna(subset=["timestamp", "score"])
    df["timestamp"] = df["timestamp"].astype(int)

    if score_transform == "neg":
        df["score"] = -df["score"]
    elif score_transform == "clip":
        df["score"] = np.maximum(-df["score"], 0)


    return (
        df.groupby("timestamp", as_index=False)["score"]
        .mean()
        .sort_values("timestamp")
    )


def get_time_intervals(fault_file):
    with fault_file.open("r") as f:
        data = json.load(f)

    intervals = []
    faults = data["faults"]
    begin = int(data["start"])
    last_end = int(data["end"])
    for index, fault in enumerate(faults, start=1):
        start = int(fault["start"]) - 100
        end = int(fault["start"] + fault["duration"]) + 100
        if index == 1:
            start = begin
        if index == len(faults):
            end = last_end
        intervals.append((index, start, end))
    return intervals


def iter_observation_runs(data_root, prefix):
    for fault_file in sorted(data_root.glob("{}*.json".format(prefix + ".fault-"))):
        run_name = fault_file.stem.replace(".fault-", ".", 1)
        metrics_dir = data_root / run_name / "metrics"
        if metrics_dir.is_dir():
            yield run_name, fault_file, metrics_dir


def load_metric_file(path):
    df = pd.read_csv(path, encoding="ISO-8859-1")
    if "timestamp" not in df.columns:
        raise ValueError("Metric file missing timestamp column: {}".format(path))

    columns = [column for column in METRIC_COLUMNS if column in df.columns]
    df = df[["timestamp"] + columns].copy()
    df["timestamp"] = pd.to_numeric(df["timestamp"], errors="coerce")
    for column in columns:
        df[column] = pd.to_numeric(df[column], errors="coerce")

    df = df.dropna(subset=["timestamp"])
    df["timestamp"] = df["timestamp"].astype(int)
    df[columns] = df[columns].ffill().fillna(0)

    if columns:
        df[columns] = MinMaxScaler().fit_transform(df[columns])

    return df.sort_values("timestamp")


def align_metric_and_score(metric_df, score_df, start, end, align="asof"):
    metric_df = metric_df[
        (metric_df["timestamp"] >= start) & (metric_df["timestamp"] <= end)
    ].copy()
    if metric_df.empty:
        return metric_df

    if align == "inner":
        return pd.merge(
            metric_df.sort_values("timestamp"),
            score_df,
            on="timestamp",
            how="inner",
        ).fillna(0)

    return pd.merge_asof(
        metric_df.sort_values("timestamp"),
        score_df,
        on="timestamp",
        direction="nearest",
    ).fillna(0)


def is_constant(series):
    return series.nunique(dropna=False) <= 1


DEVIATION_SCALE_FLOOR = 0.01


def baseline_stats(metric_df, all_windows, columns):

    ts = metric_df["timestamp"].values
    mask = np.ones(len(ts), dtype=bool)
    for start, end in all_windows:
        mask &= ~((ts >= start) & (ts <= end))
    base = metric_df[mask]
    if base.empty:
        base = metric_df
    stats = {}
    for column in columns:
        values = base[column].values
        stats[column] = (
            float(np.mean(values)) if len(values) else 0.0,
            float(np.std(values)) if len(values) else 1.0,
        )
    return stats


SPAN_TIME_OFFSET = -8 * 3600


def load_service_latency(spans_path):
    with open(spans_path) as f:
        data = json.load(f)
    records = []
    for trace in data:
        processes = trace.get("processes", {})
        proc_service = {k: processes[k].get("serviceName") for k in processes}
        for span in trace.get("spans", []):
            service = proc_service.get(span.get("processID"))
            if service is None:
                continue
            second = int(round(span["startTime"] / 1e6 + SPAN_TIME_OFFSET))
            records.append((second, service, span["duration"] / 1e6))
    if not records:
        return pd.DataFrame(columns=["timestamp", "service", "latency"])
    df = pd.DataFrame(records, columns=["timestamp", "service", "latency"])
    return df.groupby(["timestamp", "service"], as_index=False)["latency"].mean()


def service_latency_increases(spans_path, intervals, all_windows):
    
    if not Path(spans_path).exists():
        return {}
    lat = load_service_latency(spans_path)
    if lat.empty:
        return {}
    ts = lat["timestamp"].values
    out_mask = np.ones(len(ts), dtype=bool)
    for start, end in all_windows:
        out_mask &= ~((ts >= start) & (ts <= end))
    baseline = (
        lat[out_mask].groupby("service")["latency"].mean()
        if out_mask.any()
        else lat.groupby("service")["latency"].mean()
    )
    increases = {}
    for fault_index, start, end in intervals:
        window = lat[(lat["timestamp"] >= start) & (lat["timestamp"] <= end)]
        in_mean = window.groupby("service")["latency"].mean()
        increases[fault_index] = {
            service: float(value - baseline.get(service, 0.0))
            for service, value in in_mean.items()
        }
    return increases


def window_rows(
    microservice, metric_df, stats, score_df, method, run_name, fault_index,
    global_fault_index, start, end, align="asof", latency_value=0.0,
):
    columns = [column for column in METRIC_COLUMNS if column in metric_df.columns]
    df = align_metric_and_score(metric_df, score_df, start, end, align=align)
    in_window = metric_df[
        (metric_df["timestamp"] >= start) & (metric_df["timestamp"] <= end)
    ]
    if df.empty and in_window.empty:
        return []

    score_is_constant = df.empty or is_constant(df["score"])
    rows = []
    for metric in columns:
        if df.empty or score_is_constant or is_constant(df[metric]):
            correlation = 0.0
        else:
            correlation = df["score"].corr(df[metric], method=method)
        if correlation is None or math.isnan(correlation):
            correlation = 0.0

        row = {
            "run": run_name,
            "fault_index": fault_index,
            "global_fault_index": global_fault_index,
            "fault_start": start,
            "fault_end": end,
            "microservice": microservice,
            "metric": metric,
            "correlation": correlation,
            "n_obs": len(df),
            "method": method,
        }
        mean_base, std_base = (stats or {}).get(metric, (0.0, 1.0))
        row["deviation"] = (
            0.0
            if in_window.empty
            else abs(float(in_window[metric].mean()) - mean_base)
            / (std_base + DEVIATION_SCALE_FLOOR)
        )
        row["latency"] = latency_value
        rows.append(row)
    return rows


def calculate_correlations(data_root, prefix, score_df, method, align="asof"):
    rows = []
    global_fault_index = 1
    for run_name, fault_file, metrics_dir in iter_observation_runs(data_root, prefix):
        intervals = get_time_intervals(fault_file)
        all_windows = [(start, end) for _, start, end in intervals]

        loaded = {}
        for metric_file in sorted(metrics_dir.glob("*.csv")):
            try:
                metric_df = load_metric_file(metric_file)
            except ValueError:
                continue
            columns = [c for c in METRIC_COLUMNS if c in metric_df.columns]
            stats = baseline_stats(metric_df, all_windows, columns)
            loaded[metric_file.stem] = (metric_df, stats)
        latency = service_latency_increases(
            metrics_dir.parent / "spans.json", intervals, all_windows
        )
        for fault_index, start, end in intervals:
            lat_by_service = latency.get(fault_index, {})
            for microservice, (metric_df, stats) in loaded.items():
                rows.extend(
                    window_rows(
                        microservice, metric_df, stats, score_df, method, run_name,
                        fault_index, global_fault_index, start, end, align=align,
                        latency_value=lat_by_service.get(microservice, 0.0),
                    )
                )
            global_fault_index += 1
    return pd.DataFrame(rows)


def main():
    args = parse_args()
    config = dataset_config(args)

    score_df = load_score_file(config["score_file"], args.score_transform)
    result = calculate_correlations(
        config["data_root"], config["prefix"], score_df, args.method, align=args.align,
    )
    if result.empty:
        raise RuntimeError("No correlation rows were generated.")


    result = result.sort_values(
        ["global_fault_index", "correlation"], ascending=[True, False]
    )
    config["output_file"].parent.mkdir(parents=True, exist_ok=True)
    result.to_csv(config["output_file"], index=False)
    print("Wrote {}".format(config["output_file"]))


if __name__ == "__main__":
    main()
