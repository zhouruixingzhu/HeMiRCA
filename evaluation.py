import argparse
import ast
import json
import re
from pathlib import Path

import numpy as np
import pandas as pd




METRIC_CATEGORIES = {
    "cpu": ["cpu_usage_system", "cpu_usage_total", "cpu_usage_user"],
    "memory": ["memory_usage", "memory_working_set"],
    "network": ["rx_bytes", "tx_bytes"],
}

METRIC_TO_CATEGORY = {
    metric: category for category, metrics in METRIC_CATEGORIES.items() for metric in metrics
}


FAULT_CATEGORY = {
    "cpu_load": "cpu",
    "network_delay": "network",
    "network_loss": "network",
    "memory_stress": "memory",
    "mem_load": "memory",
}

DATASETS = {
    "trainticket": {
        "prefix": "TT",
        "data_root": Path("anomaly_scoring/trainticket/TT Dataset/data"),
        "result_file": Path(
            "anomaly_scoring/result/trainticket_spearman_correlation_result.csv"
        ),
        "ground_truth_file": Path("anomaly_scoring/result/trainticket_ground_truth.csv"),
    },
    "sn": {
        "prefix": "SN",
        "data_root": Path("anomaly_scoring/sn/SN Dataset/data"),
        "result_file": Path("anomaly_scoring/result/sn_spearman_correlation_result.csv"),
        "ground_truth_file": Path("anomaly_scoring/result/sn_ground_truth.csv"),
    },
}



SERVICE_ALIASES = {
    "sn": {"nginx-thrift": "nginx-web-server"},
}


def parse_args():
    parser = argparse.ArgumentParser(
        description=(
            "Evaluate HeMiRCA root cause localization. Reports service-level (RQ1) and "
            "metric-level (RQ2) hit rate HR@k and average ranking AR -- separately, as in "
            "the paper."
        )
    )
    parser.add_argument(
        "--dataset",
        choices=sorted(DATASETS),
        default="trainticket",
        help="Dataset preset used for default paths.",
    )
    parser.add_argument("--data-root", type=Path, help="Dataset data directory.")
    parser.add_argument("--result-file", type=Path, help="Correlation result CSV file.")
    parser.add_argument("--ground-truth-file", type=Path, help="Ground-truth CSV file.")
    parser.add_argument(
        "--service-top-k",
        default="1,3,5",
        help="Comma-separated top-k values for service-level HR@k.",
    )
    parser.add_argument(
        "--metric-top-k",
        default="1,5,10",
        help="Comma-separated top-k values for metric-level HR@k.",
    )
    return parser.parse_args()


def dataset_config(args):
    config = dict(DATASETS[args.dataset])
    if args.data_root:
        config["data_root"] = args.data_root
    if args.result_file:
        config["result_file"] = args.result_file
    if args.ground_truth_file:
        config["ground_truth_file"] = args.ground_truth_file
    return config


def iter_fault_files(data_root, prefix):
    return sorted(data_root.glob("{}*.json".format(prefix + ".fault-")))


def run_name_for_fault_file(fault_file):
    return fault_file.stem.replace(".fault-", ".", 1)


def normalize_microservice_name(raw_name, dataset):
    if dataset == "trainticket":
        match = re.search(r"(ts-[A-Za-z0-9-]+-service)", raw_name)
        if match:
            return match.group(1)

    if dataset == "sn" and raw_name.startswith("socialnetwork-"):
        raw_name = raw_name[len("socialnetwork-") :]

    if raw_name.endswith("_1"):
        raw_name = raw_name[:-2]
    if raw_name.endswith("-1"):
        raw_name = raw_name[:-2]

    return SERVICE_ALIASES.get(dataset, {}).get(raw_name, raw_name)


def build_ground_truth(data_root, prefix, dataset):
    rows = []
    global_fault_index = 1
    for fault_file in iter_fault_files(data_root, prefix):
        with fault_file.open("r") as f:
            data = json.load(f)
        run_name = run_name_for_fault_file(fault_file)
        for fault_index, fault in enumerate(data["faults"], start=1):
            start = int(fault["start"])
            end = int(fault["start"] + fault["duration"])
            category = FAULT_CATEGORY.get(fault["fault"])
            if category is None:
                raise KeyError(
                    "Unknown fault type {!r}; add it to FAULT_CATEGORY.".format(
                        fault["fault"]
                    )
                )
            rows.append(
                {
                    "run": run_name,
                    "fault_index": fault_index,
                    "global_fault_index": global_fault_index,
                    "fault_duration": (start, end),
                    "fault_microservice": normalize_microservice_name(
                        fault["name"], dataset
                    ),
                    "fault_type": fault["fault"],
                    "fault_category": category,

                    "root_cause_metric": METRIC_CATEGORIES[category],
                }
            )
            global_fault_index += 1
    return pd.DataFrame(rows)


def load_ground_truth(config, dataset):
    path = config["ground_truth_file"]
    truth = build_ground_truth(config["data_root"], config["prefix"], dataset)
    path.parent.mkdir(parents=True, exist_ok=True)
    truth.to_csv(path, index=False)
    return truth


def _minmax(series):
    lo, hi = series.min(), series.max()
    if hi <= lo:
        return series * 0.0
    return (series - lo) / (hi - lo)


def compute_key(sub, strategy, rank_mode, fusion_weight, fusion_method="max"):
    """Per-fault ranking key over the (service, metric) rows of one fault."""
    corr = sub["correlation"].abs() if rank_mode == "abs" else sub["correlation"]
    if strategy == "corr":
        return corr
    deviation = sub["deviation"] if "deviation" in sub.columns else sub["correlation"] * 0.0
    if strategy == "deviation":
        return deviation
    if strategy == "hybrid":

        latency = sub["latency"] if "latency" in sub.columns else sub["correlation"] * 0.0
        is_network = sub["metric"].map(METRIC_TO_CATEGORY).eq("network")
        return _minmax(deviation).where(~is_network, _minmax(latency))

    norm_corr = _minmax(sub["correlation"].abs())
    norm_dev = _minmax(deviation)
    if fusion_method == "max":
        return np.maximum(norm_corr, norm_dev)
    return fusion_weight * norm_corr + (1 - fusion_weight) * norm_dev


def service_ranks(ground_truth, result, key, strategy, rank_mode, fusion_weight,
                  fusion_method="max"):
    ranks = []
    for fault_id in ground_truth[key].unique():
        truth_row = ground_truth[ground_truth[key] == fault_id].iloc[0]
        sub = result[result[key] == fault_id]
        if sub.empty:
            ranks.append(np.nan)
            continue
        per_service = sub.assign(
            _k=compute_key(sub, strategy, rank_mode, fusion_weight, fusion_method)
        )
        best = per_service.groupby("microservice")["_k"].max()
        root = truth_row["fault_microservice"]
        if root not in best.index:
            ranks.append(np.nan)
            continue
        ranks.append(int((best > best[root]).sum()) + 1)
    return ranks


def metric_ranks(ground_truth, result, key, strategy, rank_mode, fusion_weight,
                 fusion_method="max"):
    ranks = []
    for fault_id in ground_truth[key].unique():
        truth_row = ground_truth[ground_truth[key] == fault_id].iloc[0]
        sub = result[result[key] == fault_id]
        if sub.empty:
            ranks.append(np.nan)
            continue
        keyed = compute_key(sub, strategy, rank_mode, fusion_weight, fusion_method)
        true_metrics = set(ast.literal_eval(str(truth_row["root_cause_metric"])))
        is_truth = (sub["microservice"] == truth_row["fault_microservice"]) & sub[
            "metric"
        ].isin(true_metrics)
        if not is_truth.any():
            ranks.append(np.nan)
            continue
        truth_key = keyed[is_truth].max()
        ranks.append(int((keyed > truth_key).sum()) + 1)
    return ranks


def summarize(ranks, ks):
    ranks = np.asarray(ranks, dtype=float)
    found = ranks[~np.isnan(ranks)]
    n = len(ranks)
    hr = {k: float((found <= k).sum()) / n if n else float("nan") for k in ks}
    ar = float(found.mean()) if len(found) else float("nan")
    missing = int(np.isnan(ranks).sum())
    return hr, ar, missing


def report(ground_truth, result, key, service_ks, metric_ks, strategies, rank_mode, w,
           fusion_method):
    for strategy in strategies:
        label = strategy
        if strategy == "corr":
            label = "corr ({})".format(rank_mode)
        elif strategy == "fusion":
            label = "fusion ({})".format(
                fusion_method if fusion_method == "max" else "weighted w={:.2f}".format(w)
            )
        print("--- signal: {} ---".format(label))
        s_ranks = service_ranks(
            ground_truth, result, key, strategy, rank_mode, w, fusion_method
        )
        hr, ar, miss = summarize(s_ranks, service_ks)
        print(
            "  service-level (RQ1): "
            + "  ".join("HR@{}={:5.1f}%".format(k, hr[k] * 100) for k in service_ks)
            + "  AR={:5.2f}".format(ar)
            + ("  (unmatched services: {})".format(miss) if miss else "")
        )
        m_ranks = metric_ranks(
            ground_truth, result, key, strategy, rank_mode, w, fusion_method
        )
        hr, ar, miss = summarize(m_ranks, metric_ks)
        print(
            "  metric-level  (RQ2): "
            + "  ".join("HR@{}={:5.1f}%".format(k, hr[k] * 100) for k in metric_ks)
            + "  AR={:5.2f}".format(ar)
            + ("  (unmatched pairs: {})".format(miss) if miss else "")
        )


        categories = [
            ground_truth[ground_truth[key] == fid]["fault_category"].iloc[0]
            for fid in ground_truth[key].unique()
        ]
        for cat in ["cpu", "memory", "network"]:
            idx = [i for i, c in enumerate(categories) if c == cat]
            if not idx:
                continue
            hr_c, ar_c, _ = summarize([m_ranks[i] for i in idx], metric_ks)
            print(
                "      [{:<7}] n={:<3d} ".format(cat, len(idx))
                + "  ".join("HR@{}={:5.1f}%".format(k, hr_c[k] * 100) for k in metric_ks)
                + "  AR={:5.2f}".format(ar_c)
            )


def main():
    args = parse_args()
    config = dataset_config(args)
    if not config["result_file"].exists():
        raise FileNotFoundError(
            "Result file not found: {}. Run correlation_calculation.py first.".format(
                config["result_file"]
            )
        )

    ground_truth = load_ground_truth(config, args.dataset)
    result = pd.read_csv(config["result_file"])
    result["correlation"] = pd.to_numeric(result["correlation"], errors="coerce").fillna(0)
    if "deviation" in result.columns:
        result["deviation"] = pd.to_numeric(result["deviation"], errors="coerce").fillna(0)

    key = (
        "global_fault_index"
        if "global_fault_index" in ground_truth.columns
        and "global_fault_index" in result.columns
        else "fault_index"
    )
    service_ks = [int(k) for k in args.service_top_k.split(",") if k.strip()]
    metric_ks = [int(k) for k in args.metric_top_k.split(",") if k.strip()]
    strategies = (
        ["corr", "deviation", "fusion", "hybrid"] if args.score == "all" else [args.score]
    )
    have_dev = "deviation" in result.columns
    have_lat = "latency" in result.columns
    available = {
        "corr": True,
        "deviation": have_dev,
        "fusion": have_dev,
        "hybrid": have_dev and have_lat,
    }
    dropped = [s for s in strategies if not available.get(s, False)]
    strategies = [s for s in strategies if available.get(s, False)] or ["corr"]
    if dropped:
        print("(skipping {}; rerun correlation_calculation.py to enable)".format(
            ", ".join(dropped)
        ))

    n_faults = ground_truth[key].nunique()
    print(
        "Dataset has {} faults; ranking over {} candidate (service, metric) pairs.".format(
            n_faults, result.groupby(key).size().max()
        )
    )
    report(ground_truth, result, key, service_ks, metric_ks, strategies, args.rank,
           args.fusion_weight, args.fusion_method)


if __name__ == "__main__":
    main()
