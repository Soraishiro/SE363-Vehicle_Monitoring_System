import os
import json
from ultralytics import YOLO
import shutil

ROOT = os.path.dirname(__file__)
MODEL_PATH = os.path.abspath(os.path.join(ROOT, "..", "..", "models", "yolo11n.pt"))
WORK_DIR = os.path.join(ROOT, "runs")
METRICS_FILE = os.path.join(ROOT, "model_metrics.json")


def load_baseline():
    if os.path.exists(METRICS_FILE):
        with open(METRICS_FILE, "r") as fh:
            return json.load(fh)
    return {"mAP50": 0.0}


def save_baseline(metrics):
    with open(METRICS_FILE, "w") as fh:
        json.dump(metrics, fh)


def retrain():
    # NOTE: This expects a YOLO-format data config at data/dataset.yaml
    data_cfg = os.path.join(ROOT, "data", "dataset.yaml")
    if not os.path.exists(data_cfg):
        print(f"No dataset config found at {data_cfg}. Aborting training.")
        return False

    model = YOLO(MODEL_PATH)
    print("Starting training... this may take a while")
    result = model.train(data=data_cfg, epochs=10, project=WORK_DIR, name="retrain")

    # run validation on the new trained model
    last_weights = os.path.join(WORK_DIR, "retrain", "weights", "best.pt")
    if not os.path.exists(last_weights):
        # ultralytics may save 'best.pt' or 'last.pt'
        last_weights = os.path.join(WORK_DIR, "retrain", "weights", "last.pt")

    if not os.path.exists(last_weights):
        print("Training finished but no weights found.")
        return False

    print(f"Evaluating {last_weights}")
    new_model = YOLO(last_weights)
    val = new_model.val(data=data_cfg)

    # attempt to read mAP50 metric
    mAP50 = 0.0
    if isinstance(val, dict) and "metrics" in val:
        m = val["metrics"]
        mAP50 = float(m.get("mAP50", 0.0))

    baseline = load_baseline()
    baseline_map = float(baseline.get("mAP50", 0.0))

    print(f"Baseline mAP50={baseline_map} new mAP50={mAP50}")
    if mAP50 > baseline_map:
        # replace deployed model
        shutil.copyfile(last_weights, MODEL_PATH)
        save_baseline({"mAP50": mAP50})
        print("New model is better. Replaced deployed model.")
        return True
    else:
        print("New model did not improve. Keeping existing model.")
        return False


if __name__ == "__main__":
    retrain()
