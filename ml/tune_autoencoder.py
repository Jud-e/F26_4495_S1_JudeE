"""
Tune the Autoencoder: try several network shapes, pick the best on a VALIDATION set,
then report it on a separate HOLDOUT set it has never been judged on.

    python ml/tune_autoencoder.py --input ml/data/simulator/train_normal.jsonl --test ml/data/simulator/test.jsonl
    python ml/tune_autoencoder.py --input ... --test ... --save-best     (also saves ml/models/autoencoder_tuned.joblib)

How it stays honest by:
-------------------
* The labelled test file which is split in half (stratified, fixed seed). One half is the VALIDATION
  half: it is only used to choose the network shape. The other half is the HOLDOUT half: it is
  only used to report the final numbers. Picking the best shape and reporting on the same data
  would flatter the result.
* Every shape is trained with several random seeds (--seeds, default 3) and the mean and spread
  are reported, so one lucky run cannot win.
* Shapes are ranked on the Autoencoder ALONE (no range check), because the range check catches
  the simulator's obvious attacks and would make every shape look the same.

Also prints an alert-threshold sweep for the winning shape (what you gain and lose at 50..90
instead of the usual 70). It does not change the live threshold; that stays a team decision.

Writes ml/results/tuning.md for the report.
"""
import argparse
import sys
from pathlib import Path

import joblib
import numpy as np

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "stream"))
sys.path.insert(0, str(HERE))

from autoencoder import HIDDEN_LAYERS, AutoencoderScorer, fit_autoencoder  # noqa: E402
from preprocessing import FEATURE_COLUMNS  # noqa: E402
from risk_scoring import ALERT_THRESHOLD, fit_calibration, fit_envelope, scores_to_risk  # noqa: E402
from train_autoencoder import envelope_risks, evaluate  # noqa: E402
from train_isolation_forest import load_vectors  # noqa: E402

# Each tuple is the hidden layers; the network is 12 -> ... -> 12. Smallest middle number = the squeeze.
SHAPES = [(8, 4, 8), (6, 3, 6), (16, 8, 16), (16, 4, 16), (12, 6, 12), (16, 8, 4, 8, 16)]
THRESHOLDS = (50, 60, 70, 80, 90)
DUMMY_CAL = {"values": [0, 1, 2, 3], "risks": [0, 30, 70, 100]}


def label(shape) -> str:
    return "12-" + "-".join(str(n) for n in shape) + "-12"


def split_test(y, seed=0):
    """Stratified 50/50 split of the test rows into validation and holdout index arrays."""
    rng = np.random.default_rng(seed)
    val, hold = [], []
    for cls in (0, 1):
        idx = rng.permutation(np.where(y == cls)[0])
        half = len(idx) // 2
        val += list(idx[:half]); hold += list(idx[half:])
    return np.array(sorted(val)), np.array(sorted(hold))


def run_trial(X, shape, seed, parts):
    """Train one network and return its anomaly score and 0-100 risk for each named part."""
    Xs = X.sample(frac=1.0, random_state=seed).reset_index(drop=True)
    n_fit = int(len(Xs) * 0.8)
    fit, cal = Xs.iloc[:n_fit], Xs.iloc[n_fit:]
    scaler, model = fit_autoencoder(fit, seed=seed, hidden=shape)
    base = {"scaler": scaler, "model": model, "feature_columns": FEATURE_COLUMNS}
    calibration = fit_calibration(AutoencoderScorer({**base, "calibration": DUMMY_CAL}).anomaly_scores(cal))
    scorer = AutoencoderScorer({**base, "calibration": calibration})
    out = {}
    for name, Xp in parts.items():
        score = scorer.anomaly_scores(Xp)
        out[name] = (score, scores_to_risk(score, calibration))
    return out, model.n_iter_


def metrics(score, risk, env, y, attack):
    alone = evaluate("alone", score, risk, y, attack)
    both = np.maximum(risk, env)
    comb = evaluate("combined", both, both, y, attack)
    return {"auc": alone["auc"], "recall": alone["recall"], "far": alone["far"], "r1": alone["tpr_at"][0.01],
            "c_recall": comb["recall"], "c_far": comb["far"], "c_auc": comb["auc"]}


def mean_std(rows, key):
    v = np.array([r[key] for r in rows])
    return v.mean(), v.std()


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--input", type=Path, required=True, help="normal-only training .jsonl")
    ap.add_argument("--test", type=Path, required=True, help="labelled .jsonl (_label, _attack)")
    ap.add_argument("--seeds", type=int, default=3, help="random seeds per shape (default 3)")
    ap.add_argument("--results-dir", type=Path, default=HERE / "results")
    ap.add_argument("--save-best", action="store_true", help="retrain the winner on all normal data and save it")
    ap.add_argument("--out", type=Path, default=HERE / "models" / "autoencoder_tuned.joblib")
    args = ap.parse_args()

    X, _ = load_vectors(args.input)
    Xt, recs = load_vectors(args.test)
    y = np.array([r["_label"] for r in recs])
    attack = np.array([r.get("_attack", "?") for r in recs])
    val_idx, hold_idx = split_test(y)
    envelope = fit_envelope(X)
    env_all = envelope_risks(Xt, envelope)
    parts = {"val": Xt.iloc[val_idx], "hold": Xt.iloc[hold_idx]}
    sel = {"val": val_idx, "hold": hold_idx}
    seeds = list(range(args.seeds))
    print(f"Training rows: {len(X):,}. Validation: {len(val_idx):,} rows, holdout: {len(hold_idx):,} rows. "
          f"{len(SHAPES)} shapes x {len(seeds)} seeds = {len(SHAPES) * len(seeds)} trainings.\n")

    results, cache = {}, {}
    for shape in SHAPES:
        rows = {"val": [], "hold": []}
        iters = []
        for s in seeds:
            out, n_iter = run_trial(X, shape, s, parts)
            iters.append(n_iter)
            for part, (score, risk) in out.items():
                i = sel[part]
                rows[part].append(metrics(score, risk, env_all[i], y[i], attack[i]))
                cache[(shape, s, part)] = (score, risk)
        results[shape] = rows
        auc_m, auc_s = mean_std(rows["val"], "auc")
        print(f"  {label(shape):<22} validation AUC {auc_m:.3f} +/- {auc_s:.3f}   (about {int(np.mean(iters))} passes)")

    # Rank on the Autoencoder alone: mean validation AUC, then recall at 1% false alarms.
    best = max(SHAPES, key=lambda sh: (round(mean_std(results[sh]["val"], "auc")[0], 4),
                                       mean_std(results[sh]["val"], "r1")[0]))
    default = HIDDEN_LAYERS if HIDDEN_LAYERS in results else SHAPES[0]
    print(f"\nBest shape on the validation half: {label(best)}")

    lines = [f"Autoencoder tuning. Training rows: {len(X):,}. Validation half: {len(val_idx):,} test rows; "
             f"holdout half: {len(hold_idx):,} test rows. Each shape trained with {len(seeds)} seeds (mean +/- std).", "",
             "Shapes ranked on the Autoencoder alone (no range check), validation half:", "",
             "| Shape | AUC | Recall at 1% FPR | Recall at alert line | False-alarm rate |",
             "| --- | --- | --- | --- | --- |"]
    for sh in sorted(SHAPES, key=lambda s: -mean_std(results[s]["val"], "auc")[0]):
        v = results[sh]["val"]
        a, asd = mean_std(v, "auc"); r1, _ = mean_std(v, "r1"); rc, _ = mean_std(v, "recall"); fa, _ = mean_std(v, "far")
        star = " (best)" if sh == best else (" (current default)" if sh == default else "")
        lines.append(f"| {label(sh)}{star} | {a:.3f} +/- {asd:.3f} | {r1:.3f} | {rc:.3f} | {fa:.2%} |")

    lines += ["", "Final check on the untouched holdout half (mean over seeds):", "",
              "| Shape | Autoencoder AUC | Recall | False alarms | + range check: recall | + range check: false alarms |",
              "| --- | --- | --- | --- | --- | --- |"]
    print("\nHoldout half (never used to choose the shape):")
    for name, sh in (("best", best), ("current default", default)):
        h = results[sh]["hold"]
        a, _ = mean_std(h, "auc"); rc, _ = mean_std(h, "recall"); fa, _ = mean_std(h, "far")
        cr, _ = mean_std(h, "c_recall"); cf, _ = mean_std(h, "c_far")
        lines.append(f"| {label(sh)} ({name}) | {a:.3f} | {rc:.3f} | {fa:.2%} | {cr:.3f} | {cf:.2%} |")
        print(f"  {label(sh)} ({name}): AUC {a:.3f}  recall {rc:.3f}  false alarms {fa:.2%}   "
              f"with range check: recall {cr:.3f}, false alarms {cf:.2%}")

    lines += ["", f"Alert-threshold sweep for {label(best)} (validation half, mean over seeds). The live alert line is {ALERT_THRESHOLD}.", "",
              "| Alert at risk >= | Autoencoder alone: recall | false alarms | + range check: recall | false alarms |",
              "| --- | --- | --- | --- | --- |"]
    print(f"\nAlert-threshold sweep for {label(best)} (validation half):")
    yv, ev = y[val_idx], env_all[val_idx]
    for t in THRESHOLDS:
        ar, af, br, bf = [], [], [], []
        for s in seeds:
            risk = cache[(best, s, "val")][1]
            both = np.maximum(risk, ev)
            ar.append((risk[yv == 1] >= t).mean()); af.append((risk[yv == 0] >= t).mean())
            br.append((both[yv == 1] >= t).mean()); bf.append((both[yv == 0] >= t).mean())
        lines.append(f"| {t} | {np.mean(ar):.3f} | {np.mean(af):.2%} | {np.mean(br):.3f} | {np.mean(bf):.2%} |")
        print(f"  risk >= {t}: alone recall {np.mean(ar):.3f} / false alarms {np.mean(af):.2%}   "
              f"with range check {np.mean(br):.3f} / {np.mean(bf):.2%}")

    args.results_dir.mkdir(parents=True, exist_ok=True)
    (args.results_dir / "tuning.md").write_text("\n".join(lines) + "\n")
    print(f"\nWrote {args.results_dir / 'tuning.md'}")

    if args.save_best:
        Xs = X.sample(frac=1.0, random_state=42).reset_index(drop=True)
        n_fit = int(len(Xs) * 0.8)
        fit, cal = Xs.iloc[:n_fit], Xs.iloc[n_fit:]
        scaler, model = fit_autoencoder(fit, seed=42, hidden=best)
        base = {"scaler": scaler, "model": model, "feature_columns": FEATURE_COLUMNS}
        calibration = fit_calibration(AutoencoderScorer({**base, "calibration": DUMMY_CAL}).anomaly_scores(cal))
        args.out.parent.mkdir(parents=True, exist_ok=True)
        joblib.dump({**base, "calibration": calibration, "envelope": envelope}, args.out)
        print(f"Saved the tuned model ({label(best)}) to {args.out}  (the original autoencoder.joblib is untouched)")


if __name__ == "__main__":
    main()
